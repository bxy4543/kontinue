"""HTTP method regression coverage for SDK calls with and without a body."""

from unittest import TestCase
from unittest.mock import patch

from sdk.python.kontinue import Client


class HTTPMethodTest(TestCase):
    @patch("urllib.request.urlopen")
    def test_lifecycle_methods(self, open_request):
        open_request.return_value.__enter__.return_value.read.return_value = b"{}"
        client = Client()
        client.create_sandbox(template_id="tpl")
        client.suspend("guest")
        client.resume("guest")
        client.delete_sandbox("guest")
        client.delete_template("tpl")
        methods = [call.args[0].get_method() for call in open_request.call_args_list]
        self.assertEqual(methods, ["POST", "POST", "POST", "DELETE", "DELETE"])

    @patch("urllib.request.urlopen")
    def test_resources_and_binary_file(self, open_request):
        import json

        response = open_request.return_value.__enter__.return_value
        response.read.return_value = b'{"sandboxId":"box","accessToken":"fixture"}'
        client = Client()
        sandbox = client.sandboxes.create("tpl", idle_timeout_seconds=30)
        self.assertEqual(
            json.loads(open_request.call_args.args[0].data),
            {"templateId": "tpl", "idleTimeoutSeconds": 30},
        )
        sandbox.files.write("/tmp/data", bytes([0, 1, 254, 255]), mode=0o600)
        self.assertEqual(json.loads(open_request.call_args.args[0].data)["content"], "AAH+/w==")
        with self.assertRaises(TypeError):
            client.create_sandbox(timeout_ms=30000)

    @patch("urllib.request.urlopen")
    def test_template_and_volume_options(self, open_request):
        import json

        open_request.return_value.__enter__.return_value.read.return_value = b"{}"
        client = Client()
        client.templates.create(base_image="guest", template_id="tpl", pin_in_l1_tmpfs=True)
        body = json.loads(open_request.call_args.args[0].data)
        self.assertEqual(body["templateId"], "tpl")
        self.assertEqual(body["baseImage"], "guest")
        self.assertIs(body["pinInL1Tmpfs"], True)
        client.volumes.create(volume_id="vol")
        self.assertEqual(json.loads(open_request.call_args.args[0].data)["volumeId"], "vol")
        with self.assertRaises(TypeError):
            client.templates.create(baseImage="guest")
        with self.assertRaises(TypeError):
            client.sandboxes.list(templateId="tpl")

    @patch("urllib.request.urlopen")
    def test_fork_uses_the_same_guest_fields_as_create(self, open_request):
        import json

        open_request.return_value.__enter__.return_value.read.return_value = b"{}"
        client = Client()
        options = {
            "sandbox_id": "child",
            "idle_timeout_seconds": 0,
            "volumes": [{"volume_id": "data", "mount_path": "/data", "read_only": True}],
        }
        client.create_sandbox(**options)
        create = json.loads(open_request.call_args.args[0].data)
        client.fork("parent", children=[options])
        self.assertEqual(json.loads(open_request.call_args.args[0].data)["children"], [create])
        self.assertEqual(create["idleTimeoutSeconds"], 0)
        self.assertEqual(
            create["volumes"], [{"volumeId": "data", "mountPath": "/data", "readOnly": True}]
        )
        with self.assertRaises(TypeError):
            client.fork("parent", children=[{"sandboxId": "child"}])

    @patch("urllib.request.urlopen")
    def test_retry_only_keyed_writes(self, open_request):
        from unittest.mock import MagicMock
        from urllib.error import HTTPError

        from sdk.python.kontinue import APIError

        client = Client(retries=1)
        response = MagicMock()
        response.__enter__.return_value.read.return_value = b"{}"
        keys = []
        for call in (client.create_sandbox, lambda: client.fork("box")):
            busy = HTTPError("", 503, "busy", {}, None)
            open_request.side_effect = [busy, response]
            call()
            self.assertTrue(busy.closed)
            first, second = [args.args[0] for args in open_request.call_args_list[-2:]]
            key = first.get_header("Idempotency-key")
            self.assertTrue(key)
            self.assertEqual(key, second.get_header("Idempotency-key"))
            keys.append(key)
        self.assertNotEqual(*keys)
        busy = HTTPError("", 503, "busy", {}, None)
        open_request.side_effect = [busy, response]
        with self.assertRaises(APIError):
            client.snapshot("box")
        self.assertTrue(busy.closed)

    def test_stream_timeout(self):
        from sdk.python.kontinue import Sandbox

        client = Client()
        box = Sandbox(client, {"sandboxId": "box", "accessToken": "token"})
        events = [{"type": "exit", "exitCode": 124, "timedOut": True}]
        with (
            patch.object(client, "_sandbox_request", return_value={"pid": 1}),
            patch.object(client, "_sandbox_stream", return_value=events),
        ):
            result = box.commands.run("sleep 1", on_stdout=lambda _: None, raise_on_error=False)
        self.assertTrue(result.timed_out)
        self.assertEqual(result.exit_code, 124)
