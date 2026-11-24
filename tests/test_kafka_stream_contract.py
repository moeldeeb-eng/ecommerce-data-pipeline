import io
import json
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from orchestration import kafka_stream as stream


class KafkaStreamContractTests(unittest.TestCase):
    def test_batch_roundtrip_and_replay_keep_identical_bytes(self):
        with tempfile.TemporaryDirectory() as root:
            source = Path(root) / "source"
            source.mkdir()
            metadata = {}
            for name in stream.DATA_FILES:
                data = (name + "\r\n").encode()
                (source / name).write_bytes(data)
                metadata[name] = dict(bytes=len(data), sha256=stream.digest(data))
            (source / "manifest.json").write_text(json.dumps(dict(
                batch_type="new_orders_only", parent_run_id="store_v1",
                batch_id="kafka_demo_001", files=metadata)), encoding="utf-8")
            payload = stream.pack(source)
            files, descriptor = stream.unpack(payload, b"store_v1")
            self.assertEqual(descriptor["raw_manifest_sha256"],
                             stream.pipeline.sha(source / "manifest.json"))
            target = Path(root) / "received" / "kafka_demo_001"
            stream.restore(files, target)
            stream.restore(files, target)
            self.assertEqual((target / "orders.csv").read_bytes(), b"orders.csv\r\n")
            (target / "orders.csv").write_bytes(b"tampered")
            with self.assertRaisesRegex(ValueError, "Local batch differs"):
                stream.restore(files, target)
            with self.assertRaisesRegex(ValueError, "manifest mismatch"):
                stream.unpack(payload, b"another_run")
            files["orders.csv"] = b"tampered"
            archive = io.BytesIO()
            with zipfile.ZipFile(archive, "w") as z:
                for name, data in files.items():
                    z.writestr(name, data)
            with self.assertRaisesRegex(ValueError, "differs from manifest"):
                stream.unpack(archive.getvalue(), b"store_v1")

    def test_offset_remains_uncommitted_if_pipeline_fails(self):
        consumer = Mock()
        message = Mock()
        message.error.return_value = None
        with patch.object(stream, "process", side_effect=RuntimeError("quality failed")):
            with self.assertRaisesRegex(RuntimeError, "quality failed"):
                stream.consume_one(consumer, message)
        consumer.commit.assert_not_called()

    def test_success_acknowledges_only_processed_message(self):
        consumer = Mock()
        consumer.commit.return_value = [SimpleNamespace(error=None)]
        message = Mock()
        message.error.return_value = None
        message.partition.return_value = 0
        message.offset.return_value = 3
        with patch.object(stream, "process", return_value={"batch_id": "kafka_demo_001"}):
            stream.consume_one(consumer, message)
        consumer.commit.assert_called_once_with(message=message, asynchronous=False)
