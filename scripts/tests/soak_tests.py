from types import SimpleNamespace
import unittest
from unittest.mock import patch

import soak_agent as agent
from soak_stats import Stats


class SoakStats(unittest.TestCase):
    def test_fixed_histogram_and_overflow(self):
        stats = Stats()
        self.assertIsNone(stats.summary()['latency_ms']['p99'])
        capacity = len(stats.buckets)
        for _ in range(9500):
            stats.record(0.001024)
        for _ in range(400):
            stats.record(0.002048)
        for _ in range(100):
            stats.record(90)
        self.assertEqual(len(stats.buckets), capacity)
        self.assertEqual(sum(stats.buckets), 10000)
        self.assertEqual(stats.buckets[-1], 100)
        self.assertEqual(stats.summary()['latency_ms'], {
            'p50': 1.024, 'p95': 1.024, 'p99': 2.048, 'max': 90000,
        })
        self.assertEqual(stats.percentile(1), 90000)

    def test_pacing_budget_survives_a_full_batch(self):
        def record(client, model, rng, stats):
            model.next_id += 1
            stats.record(0.01)

        stats = Stats()
        with patch.object(agent, 'perform_operation', record), \
                patch.object(agent.time, 'monotonic', return_value=0), \
                patch.object(agent.time, 'sleep'):
            pacer = agent.Pacer(seconds=65, rate=1, max_operations=65)
            for first, expected in [(1, 64), (3, 65)]:
                models = [agent.SessionModel(first), agent.SessionModel(first + 1)]
                agent.business_workload('localhost', models, pacer=pacer, clients=4, seed=1, stats=stats)
                self.assertEqual(stats.operations, expected)
                self.assertEqual(pacer.operations, expected)
                self.assertTrue(all(model.next_id <= agent.MAX_REQUESTS + 1 for model in models))

    def test_rejects_partial_batch_beyond_stream_limit(self):
        arguments = SimpleNamespace(sessions=64, clients=1, seconds=65472 * 32 + 1, rate=1)
        with self.assertRaisesRegex(ValueError, 'journal stream IDs'):
            agent.soak_business(None, None, None, None, arguments)
