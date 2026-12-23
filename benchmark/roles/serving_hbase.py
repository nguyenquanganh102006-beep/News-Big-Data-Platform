"""HBase 2 Java client. Each access pattern uses a bounded prefix scan."""
import re
import subprocess
import time

from wide_facts import INDEX


def bounds(generation, bucket):
    if not re.fullmatch("[0-9a-f]{32}", generation) or "\x00" in bucket:
        raise ValueError("Unexpected HBase partition")
    prefix = generation.encode("ascii") + b":" + bucket.encode("utf8")
    return prefix + b"\0", prefix + b"\1"


def create_table(admin, descriptor):
    # getClusterMetrics can succeed while Master still rejects DDL.
    for attempt in range(31):
        try:
            admin.createTable(descriptor)
            return
        except Exception as error:
            if "PleaseHoldException: Master is initializing" not in str(error) or attempt == 30:
                raise
            time.sleep(2)


def wait_table(admin, table):
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        try:
            if admin.isTableAvailable(table):
                return
        except Exception as error:
            if not any(reason in str(error) for reason in (
                "NotServingRegionException", "RegionOpeningException",
                "PleaseHoldException: Master is initializing")):
                raise
        time.sleep(2)
    raise TimeoutError("HBase table unavailable after restart")


class HBaseStore:
    def __init__(self, namespace, create=False):
        if not re.fullmatch("role_[a-f0-9]{32}", namespace):
            raise ValueError("Expected private HBase namespace")
        import jpype
        classpath = subprocess.check_output(["/opt/hbase/bin/hbase", "classpath"], text=True).strip()
        jpype.startJVM("-Xmx768m", "-XX:ActiveProcessorCount=1", "--add-opens=java.base/java.nio=ALL-UNNAMED",
                       classpath=classpath.split(":"), convertStrings=True)
        base = "org.apache.hadoop.hbase."
        def client(name):
            return jpype.JClass(base + "client." + name)
        self.version = jpype.JClass(base+"util.VersionInfo").getVersion()
        self.array = jpype.JArray(jpype.JByte)
        self.family, self.cell = self.array(b"d"), self.array(b"v")
        self.Put, self.Get, self.Scan = client("Put"), client("Get"), client("Scan")
        self.batch = jpype.JClass("java.util.ArrayList")
        config = jpype.JClass(base+"HBaseConfiguration").create()
        config.set("hbase.zookeeper.quorum", "serving-hbase")
        config.setInt("hbase.client.retries.number", 4)
        config.setInt("hbase.client.operation.timeout", 30000)
        for attempt in range(12):
            connection = None
            try:
                connection = client("ConnectionFactory").createConnection(config)
                admin = connection.getAdmin()
                if admin.getClusterMetrics().getLiveServerMetrics().isEmpty():
                    raise RuntimeError("Waiting for HBase region server")
                break
            except Exception:
                if connection is not None:
                    connection.close()
                if attempt == 11:
                    raise
                time.sleep(4)
        self.connection = connection
        self.tables = {}
        try:
            for name in ("pointers", "facts", *INDEX):
                table = jpype.JClass(base+"TableName").valueOf(namespace + "_" + name)
                if create:
                    descriptor = client("TableDescriptorBuilder").newBuilder(table)
                    descriptor.setColumnFamily(client("ColumnFamilyDescriptorBuilder").of(self.family))
                    create_table(admin, descriptor.build())
                else:
                    wait_table(admin, table)
                self.tables[name] = connection.getTable(table)
        finally:
            admin.close()

    def close(self):
        for table in self.tables.values():
            table.close()
        self.connection.close()

    def put(self, row, value):
        put = self.Put(self.array(row))
        put.addColumn(self.family, self.cell, self.array(value.encode("utf8")))
        return put

    def cas(self, name, expected, body):
        key = name.encode("utf8")
        builder = self.tables["pointers"].checkAndMutate(self.array(key), self.family).qualifier(self.cell)
        op = builder.ifNotExists() if expected is None else builder.ifEquals(self.array(expected.encode("utf8")))
        return bool(op.thenPut(self.put(key, body)))

    def get(self, name):
        result = self.tables["pointers"].get(self.Get(self.array(name.encode("utf8"))))
        return None if result.isEmpty() else bytes(result.getValue(self.family, self.cell)).decode("utf8")

    def write(self, table, generation, rows):
        for i in range(0, len(rows), 128):
            batch = self.batch()
            for pk, sk, value in rows[i:i+128]:
                start, _ = bounds(generation, pk)
                batch.add(self.put(start + sk.encode("utf8"), value))
            self.tables[table].put(batch)

    def read(self, table, generation, pk):
        start, stop = bounds(generation, pk)
        scan = self.Scan().withStartRow(self.array(start)).withStopRow(self.array(stop))
        scan.setCaching(256)
        scanner = self.tables[table].getScanner(scan)
        try:
            for row in scanner:
                key = bytes(row.getRow())
                if not key.startswith(start):
                    raise ValueError("HBase partition boundary violated")
                yield key[len(start):].decode("utf8"), bytes(row.getValue(self.family, self.cell)).decode("utf8")
        finally:
            scanner.close()

    def count(self, table, generation):
        import jpype
        prefix = generation.encode("ascii") + b":"
        scan = self.Scan().withStartRow(self.array(prefix)).withStopRow(self.array(prefix[:-1]+b";"))
        scan.setFilter(jpype.JClass("org.apache.hadoop.hbase.filter.KeyOnlyFilter")())
        scan.setCaching(512)
        scanner = self.tables[table].getScanner(scan)
        try:
            return sum(1 for _ in scanner)
        finally:
            scanner.close()
