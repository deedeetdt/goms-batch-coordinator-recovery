"""Render a captioned MP4 from captured process events. Requires Pillow and FFmpeg."""
import argparse
import json
from pathlib import Path
import subprocess
import tempfile

from PIL import Image, ImageDraw, ImageFont


CAPTIONS = {
    "gate_enter": "The runner reached the named failpoint",
    "client_retry": "The same request ID returned its original job",
    "held_winner": "A partition already has a durable winner",
    "fault_confirmed": "The runner confirmed the process fault",
    "restart_launch": "The supervisor launched the coordinator again",
    "ready": "The active coordinator established its epoch",
    "reconciled": "Worker inventory rebuilt the scheduler cache",
    "worker_observed": "The worker observed the replacement epoch",
    "resumed": "The supervisor resumed the former leader",
    "stale_execute": "The runner tested an old dispatch at that worker",
    "former_result": "The runner requested a result from the former leader",
    "stale_select": "The active coordinator checked the old selection epoch",
    "retry_selection": "The client retried the interrupted selection",
    "lost_reply": "The original client call ended without a reply",
    "complete": "All three final partitions have selected winners",
    "result_observed": "The client read the completed manifest",
}


def font(names, size):
    for name in names:
        try:
            return ImageFont.truetype(name, size)
        except OSError:
            continue
    return ImageFont.load_default(size=size)


def observed_fields(event):
    keys = ("label", "node", "epoch", "part", "worker", "workers", "partitions",
            "returned_job", "same", "rejected", "status", "pid")
    fields = [f"{key}={event[key]}" for key in keys if key in event]
    if event.get("object"):
        fields.append("attempt=" + event["object"]["attempt"][:12])
    return ", ".join(fields) or event["event"]


def render(events, title, run_id, output):
    steps = [e for e in events if e["event"] in CAPTIONS
             and not (e["event"] == "reconciled" and not e.get("job"))]
    if not any(e["event"] == "fault_confirmed" for e in steps):
        raise ValueError("a captured fault is required for the demonstration")

    sans = ["DejaVuSans.ttf", "/System/Library/Fonts/Helvetica.ttc"]
    body = font(sans, 26)
    small = font(sans, 20)
    mono = font(["DejaVuSansMono.ttf", "/System/Library/Fonts/Menlo.ttc"], 19)
    heading = font(["DejaVuSans-Bold.ttf", "/System/Library/Fonts/Helvetica.ttc"], 36)

    with tempfile.TemporaryDirectory() as tmp:
        frames = Path(tmp)
        for index, current in enumerate(steps):
            frame = Image.new("RGB", (1280, 720), "#111b24")
            draw = ImageDraw.Draw(frame)
            draw.text((50, 30), title, font=heading, fill="white")
            draw.text((50, 90), f"{run_id}   •   recorded events, paced for reading",
                      font=small, fill="#a7c6d1")
            draw.line((50, 138, 1230, 138), fill="#48606a", width=2)
            window = steps[max(0, index - 4):index + 1]
            for row, event in enumerate(window):
                y = 182 + row * 90
                color = "#69deb9" if event is current else "#b4c4cc"
                draw.text((50, y), f"{event['ms']/1000:.3f} s", font=mono, fill=color)
                draw.text((205, y - 3), CAPTIONS[event["event"]], font=body, fill=color)
                draw.text((207, y + 31), observed_fields(event), font=mono, fill="#a7bdc8")
            draw.line((50, 650, 1230, 650), fill="#48606a", width=2)
            draw.text((50, 665), f"Event {current['seq']}   •   {current['event']}",
                      font=small, fill="white")
            frame.save(frames / f"{index:04}.png")
        output.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run(["ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "error", "-y",
                        "-framerate", "1/2", "-i", str(frames / "%04d.png"), "-c:v", "libx264",
                        "-r", "24", "-pix_fmt", "yuv420p", "-movflags", "+faststart",
                        str(output)], check=True)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("trace", type=Path)
    cli.add_argument("out", type=Path)
    cli.add_argument("--title", required=True)
    cli.add_argument("--run-id", required=True)
    args = cli.parse_args()
    trace = [json.loads(line) for line in args.trace.read_text().splitlines() if line]
    render(trace, args.title, args.run_id, args.out)
