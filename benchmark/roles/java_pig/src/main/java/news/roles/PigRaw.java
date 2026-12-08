package news.roles;

import java.util.Properties;
import org.apache.pig.ExecType;
import org.apache.pig.PigServer;
import org.apache.pig.backend.executionengine.ExecJob;

/** Functional ETL only: preserve encoded raw rows and aggregate by source. */
public final class PigRaw {
    private static String path(String value) {
        if (!value.matches("/work/[A-Za-z0-9_./-]+") || value.contains(".."))
            throw new IllegalArgumentException("Private ASCII work path required");
        return value;
    }
    private static void checked(ExecJob job) throws Exception {
        if (job.getStatus() != ExecJob.JOB_STATUS.COMPLETED)
            throw new IllegalStateException("Pig job did not complete: " + job.getStatus());
    }
    public static void main(String[] args) throws Exception {
        if (args.length != 3) throw new IllegalArgumentException("input, restored, counts required");
        Properties properties = new Properties();
        properties.setProperty("fs.defaultFS", "file:///");
        properties.setProperty("mapreduce.framework.name", "local");
        properties.setProperty("mapreduce.jobtracker.address", "local");
        PigServer pig = new PigServer(ExecType.LOCAL, properties);
        try {
            pig.setDefaultParallel(1);
            pig.registerQuery("A = LOAD '"+path(args[0])+"' USING PigStorage('\\t') AS (ordinal:long,payload:chararray,source:chararray);");
            pig.registerQuery("B = ORDER A BY ordinal;");
            checked(pig.store("B",path(args[1]),"PigStorage('\\t')"));
            pig.registerQuery("G = GROUP A BY source;");
            pig.registerQuery("C = FOREACH G GENERATE group AS source, COUNT(A) AS rows;");
            checked(pig.store("C",path(args[2]),"PigStorage('\\t')"));
        } finally { pig.shutdown(); }
        System.out.println("ROLE_PIG_ETL_COMPLETE");
    }
}
