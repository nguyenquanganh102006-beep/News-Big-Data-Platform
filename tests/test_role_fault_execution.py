import unittest

from benchmark.roles.fault_trial import processor_execution_proof


def check_durable_projection_needs_no_second_transform():
    proof = processor_execution_proof(
        'spark', {'processor': 'spark', 'processor_calls': []},
        {'processor': 'spark', 'processor_calls': [{'rows': 500}]})
    assert proof == {'before_crash_calls': 1, 'recovery_calls': 0}


def check_replay_before_transform_requires_recovery_execution():
    assert processor_execution_proof(
        'flink', {'processor': 'flink', 'processor_calls': [{'rows': 500}]},
        {'processor': 'flink', 'processor_calls': []})['recovery_calls'] == 1
    with unittest.TestCase().assertRaisesRegex(AssertionError, 'No candidate'):
        processor_execution_proof(
            'flink', {'processor': 'flink', 'processor_calls': []},
            {'processor': 'flink', 'processor_calls': []})


def check_other_processor_cannot_supply_crash_proof():
    with unittest.TestCase().assertRaises(AssertionError):
        processor_execution_proof(
            'spark', {'processor': 'spark', 'processor_calls': []},
            {'processor': 'flink', 'processor_calls': [{'rows': 500}]})


class FaultExecutionTests(unittest.TestCase):
    test_durable_projection = staticmethod(check_durable_projection_needs_no_second_transform)
    test_recovery_execution = staticmethod(check_replay_before_transform_requires_recovery_execution)
    test_processor_identity = staticmethod(check_other_processor_cannot_supply_crash_proof)
