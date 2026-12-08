import unittest
from unittest.mock import patch

from benchmark.roles.docker_resources import cpu_interval,Engine


class DockerResourceTests(unittest.TestCase):
    def sample(self,identity,usage,stamp):
        return {'container_id':identity,'cpu_total_ns':usage,'engine_read':stamp}

    def test_cpu_is_nanoseconds_per_actual_elapsed_interval(self):
        before=self.sample('a',1_000_000_000,'2026-12-01T00:00:00Z')
        after=self.sample('a',2_200_000_000,'2026-12-01T00:00:02Z')
        self.assertEqual(cpu_interval(before,after),{'cpu_seconds':1.2,'interval_seconds':2.0,'average_cpu_cores':.6})

    def test_same_service_name_with_new_container_is_not_a_valid_delta(self):
        with self.assertRaisesRegex(AssertionError,'different containers'):
            cpu_interval(self.sample('old',1,'2026-12-01T00:00:00Z'),
                         self.sample('new',10,'2026-12-01T00:00:02Z'))

    def test_counter_reset_is_a_gap(self):
        with self.assertRaisesRegex(AssertionError,'reset'):
            cpu_interval(self.sample('a',100,'2026-12-01T00:00:00Z'),
                         self.sample('a',1,'2026-12-01T00:00:02Z'))

    def test_cached_sample_with_same_timestamp_cannot_create_a_rate(self):
        with self.assertRaisesRegex(AssertionError,'advance'):
            cpu_interval(self.sample('a',100,'2026-12-01T00:00:00Z'),
                         self.sample('a',101,'2026-12-01T00:00:00Z'))

    def test_real_docker_nanosecond_timestamps_work_on_python_310(self):
        before=self.sample('a',1_000_000_000,'2026-12-01T00:00:00.123456789Z')
        after=self.sample('a',2_200_000_000,'2026-12-01T00:00:02.223456789Z')
        result=cpu_interval(before,after)
        self.assertEqual(result['interval_seconds'],2.1)
        self.assertAlmostEqual(result['average_cpu_cores'],1.2/2.1)

    def test_uninitialized_oneshot_timestamp_is_not_an_ancient_cpu_window(self):
        with self.assertRaisesRegex(AssertionError,'Uninitialized'):
            cpu_interval(self.sample('a',0,'0001-01-01T00:00:00Z'),
                         self.sample('a',100,'2026-12-01T00:00:00Z'))

    def test_transient_pipe_failure_retries_only_read_requests_and_retains_gaps(self):
        engine=object.__new__(Engine);engine.transport_errors=[]
        with patch.object(engine,'_get_once',side_effect=[OSError(22,'pipe'),{'ok':True}]) as request:
            with patch('benchmark.roles.docker_resources.time.sleep'):
                result=engine.get('/v1.49/containers/json')
        self.assertEqual(result,{'ok':True})
        self.assertEqual(request.call_count,2)
        self.assertEqual(len(engine.transport_errors),1)

    def test_permanent_pipe_failure_is_not_reported_as_valid_zero_usage(self):
        engine=object.__new__(Engine);engine.transport_errors=[]
        with patch.object(engine,'_get_once',side_effect=OSError(22,'pipe')) as request:
            with patch('benchmark.roles.docker_resources.time.sleep'):
                with self.assertRaises(OSError):engine.get('/v1.49/containers/json')
        self.assertEqual(request.call_count,3)
        self.assertEqual(len(engine.transport_errors),3)

    def test_backend_services_are_observed_but_other_projects_are_excluded(self):
        engine=object.__new__(Engine)
        rows=[{'Id':service,'Labels':{'com.docker.compose.project':project,'com.docker.compose.service':service}}
              for project,service in [('news-role-benchmark','worker'),('news-role-benchmark','layout-worker'),
                                      ('news-role-benchmark','namenode'),('cvat','server')]]
        with patch.object(engine,'get',return_value=rows):
            self.assertEqual({row['Id'] for row in engine.containers()},{'worker','layout-worker','namenode'})
            self.assertEqual({row['Id'] for row in engine.workers()},{'worker','layout-worker'})


if __name__=='__main__':
    unittest.main()
