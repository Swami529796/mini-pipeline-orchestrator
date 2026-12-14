"""Tiny task functions used by the tests (referenced as steps_for_tests:<function>)."""
import time
from pathlib import Path


def sleep_task(seconds=0.5):
    time.sleep(seconds)
    return f"slept {seconds}s"


def fail_task(message="boom"):
    raise RuntimeError(message)


def flaky(context, fail_times=2):
    """Fails on the first `fail_times` attempts, then succeeds."""
    if context.attempt <= fail_times:
        raise ConnectionError(f"attempt {context.attempt} could not connect")
    return f"worked on attempt {context.attempt}"


def copy_upper(context, suffix=""):
    text = context.input("src").read_text()
    context.output("dst").write_text(text.upper() + suffix)
    return "copied"


def fail_if_exists(context, flag):
    if Path(flag).exists():
        raise ValueError(f"{flag} is present")
    context.output("out").write_text("ok")
