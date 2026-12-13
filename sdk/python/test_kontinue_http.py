"""HTTP method regression coverage for SDK calls with and without a body."""
from unittest import TestCase
from unittest.mock import patch

from sdk.python.kontinue import Client


class HTTPMethodTest(TestCase):
    @patch("urllib.request.urlopen")
    def test_lifecycle_methods(self, open_request):
        open_request.return_value.__enter__.return_value.read.return_value = b"{}"
        client = Client()
        client.create_sandbox(templateId="tpl")
        client.suspend("guest")
        client.resume("guest")
        client.delete_sandbox("guest")
        client.delete_template("tpl")
        methods = [call.args[0].get_method() for call in open_request.call_args_list]
        self.assertEqual(methods, ["POST", "POST", "POST", "DELETE", "DELETE"])

    @patch("urllib.request.urlopen")
    def test_retry_only_keyed_writes(self, open_request):
        from urllib.error import HTTPError
        from unittest.mock import MagicMock

        from sdk.python.kontinue import APIError

        client = Client(retries=1)
        response = MagicMock()
        response.__enter__.return_value.read.return_value = b"{}"
        keys = []
        for call in (client.create_sandbox, lambda: client.fork("box")):
            open_request.side_effect = [HTTPError("", 503, "busy", {}, None), response]
            call()
            first, second = [args.args[0] for args in open_request.call_args_list[-2:]]
            key = first.get_header("Idempotency-key")
            self.assertTrue(key)
            self.assertEqual(key, second.get_header("Idempotency-key"))
            keys.append(key)
        self.assertNotEqual(*keys)
        open_request.side_effect = [HTTPError("", 503, "busy", {}, None), response]
        with self.assertRaises(APIError):
            client.snapshot("box")

    def test_stream_timeout(self):
        from sdk.python.kontinue import Sandbox

        client = Client()
        box = Sandbox(client, {"sandboxId": "box", "accessToken": "token"})
        events = [{"type": "exit", "exitCode": 124, "timedOut": True}]
        with patch.object(client, "_sandbox_request", return_value={"pid": 1}), \
             patch.object(client, "_sandbox_stream", return_value=events):
            result = box.commands.run("sleep 1", on_stdout=lambda _: None, raise_on_error=False)
        self.assertTrue(result.timed_out)
        self.assertEqual(result.exit_code, 124)
