import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from visual import VisualRun


class VisualRunTest(unittest.TestCase):
    def test_final_page_preserves_order_and_escapes_event_text(self):
        with tempfile.TemporaryDirectory() as td, patch("visual.webbrowser.open") as browser:
            root = Path(td)
            view = VisualRun(open_browser=False)
            view.start(root, dict(mode="B", fault="coord", delay=.5))
            events = [dict(event="run_error", seq=i, ms=i, detail="</script>") for i in (1, 2)]
            (root / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in events))
            view.finish(None)
            script = (root / "visual-data.js").read_text()
            saved = json.loads(script.removeprefix("window.updateTrial(").removesuffix(");"))
            self.assertEqual(saved["events"], events)
            self.assertTrue(saved["finished"])
            self.assertIsNone(saved["result"])
            self.assertNotIn("</script>", script)
            self.assertIn(script, (root / "visual.html").read_text())
            browser.assert_not_called()
