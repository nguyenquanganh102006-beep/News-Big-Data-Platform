"""Read-only Docker Engine resource counters via the current Windows context.

No SDK/dependency install or changes to candidate containers. Container CPU is
cumulative nanoseconds; deltas must use two samples of the SAME container ID.
"""
import argparse
from datetime import datetime
import http.client
import io
import json
import re
import subprocess
import time
from urllib.parse import quote


class PipeSocket:
    def __init__(self, stream):
        self.stream = stream

    def makefile(self, mode):
        assert mode == 'rb'
        return io.BufferedReader(self.stream)


class Engine:
    def __init__(self):
        endpoint = json.loads(subprocess.check_output(
            ['docker', 'context', 'inspect', '--format', '{{json .Endpoints.docker.Host}}'], text=True))
        assert endpoint.startswith('npipe://'), 'This host observer currently supports Windows named-pipe contexts only'
        self.pipe = endpoint.removeprefix('npipe://').replace('/', '\\')
        self.transport_errors=[]

    def get(self, resource):
        assert resource.startswith('/v1.49/') and '\r' not in resource and '\n' not in resource
        for attempt in range(3):
            try:return self._get_once(resource)
            except OSError as error:
                self.transport_errors.append({'at':time.time(),'resource':resource,'attempt':attempt+1,'error':repr(error)})
                if attempt==2:raise
                time.sleep(.05*(attempt+1))

    def _get_once(self,resource):
        with open(self.pipe, 'r+b', buffering=0) as stream:
            request = ('GET '+resource+' HTTP/1.1\r\nHost: docker\r\nConnection: close\r\n\r\n').encode('ascii')
            stream.write(request)
            response = http.client.HTTPResponse(PipeSocket(stream))
            response.begin()
            body = response.read()
            if response.status != 200:
                raise RuntimeError(f'Docker GET {resource}: {response.status}: {body[:500]!r}')
            return json.loads(body)

    def stats(self, container):
        assert re.fullmatch(r'[A-Za-z0-9_.-]+', container)
        started = time.time()
        raw = self.get('/v1.49/containers/'+quote(container, safe='')+'/stats?stream=false&one-shot=true')
        memory = raw['memory_stats']
        if 'usage' not in memory or 'limit' not in memory:
            raise RuntimeError('Container has no live memory counters yet or has already exited')
        fields = memory.get('stats', {})
        inactive = fields.get('inactive_file', fields.get('cache', 0))
        return {'observed_at': started, 'request_finished_at': time.time(),
                'container_id': raw['id'], 'name': raw['name'], 'engine_read': raw['read'],
                'cpu_total_ns': raw['cpu_stats']['cpu_usage']['total_usage'],
                'memory_usage_bytes': memory['usage'], 'memory_limit_bytes': memory['limit'],
                'memory_working_set_bytes': memory['usage']-inactive,
                'memory_max_usage_bytes': memory.get('max_usage'),
                'pids_current': raw.get('pids_stats', {}).get('current'),
                'networks': raw.get('networks', {}), 'blkio_stats': raw.get('blkio_stats', {})}

    def containers(self):
        filters=json.dumps({'label':['com.docker.compose.project=news-role-benchmark'],'status':['running']})
        rows=self.get('/v1.49/containers/json?filters='+quote(filters,safe=''))
        return [row for row in rows if row.get('Labels',{}).get('com.docker.compose.project')=='news-role-benchmark']

    def workers(self):
        return [row for row in self.containers() if row.get('Labels',{}).get('com.docker.compose.service') in ('worker','layout-worker')]


def cpu_interval(before,after):
    assert before['container_id']==after['container_id'], 'Do not compare counters from different containers'
    delta=after['cpu_total_ns']-before['cpu_total_ns']
    assert delta>=0, 'CPU counter reset; preserve a gap instead of reporting negative usage'
    def stamp(value):
        # Docker emits RFC3339Nano; Python 3.10 fromisoformat rejects nine
        # fractional digits. Normalize explicitly to microsecond precision.
        match=re.fullmatch(r'(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:\d{2})',value)
        assert match, 'Invalid Docker sample timestamp'
        fraction=(match[2] or '').ljust(6,'0')[:6]
        parsed=datetime.fromisoformat(match[1]+'.'+fraction+match[3].replace('Z','+00:00'))
        assert parsed.year>=2000, 'Uninitialized Docker sample timestamp'
        return parsed
    started=stamp(before['engine_read'])
    ended=stamp(after['engine_read'])
    elapsed=(ended-started).total_seconds()
    assert elapsed>0, 'Docker sample timestamps must advance'
    return {'cpu_seconds':delta/1e9,'interval_seconds':elapsed,
            'average_cpu_cores':delta/1e9/elapsed}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('container')
    print(json.dumps(Engine().stats(parser.parse_args().container)), flush=True)
