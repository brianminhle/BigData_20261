"""Kafka acknowledgement handling for OpenSky observations."""

import unittest
from unittest.mock import Mock

from airtraffic.ingestion.collector import publish_states


class KafkaTests(unittest.TestCase):
    def test_all_messages_are_acknowledged(self):
        producer = Mock()
        events = [{"observation_id": str(i)} for i in range(3)]
        self.assertEqual(publish_states(events, producer, "states", max_pending=2), 3)
        self.assertEqual(producer.send.return_value.get.call_count, 3)

    def test_failed_ack_stops_publication(self):
        producer = Mock()
        producer.send.return_value.get.side_effect = TimeoutError
        with self.assertRaises(TimeoutError):
            publish_states([{"observation_id": "a"}] * 2, producer, "states", max_pending=1)
        self.assertEqual(producer.send.call_count, 1)
