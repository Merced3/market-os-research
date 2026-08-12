# Testing Standards & Guidelines

This document outlines the strict engineering standards for all unit and integration tests within this repository. All developers and AI agents (e.g., CodeX) must adhere to these rules when creating or refactoring tests.

**If you want to run all tests:** `python -m pytest tests/ -v` *(Make sure your python enviroment is enabled)*

Any specific test you want to run in the `tests/` folder will say in that specific test script, it will have detialed instructions near the top of each script. If you want a more complicated or detialed test, run the harness script found in `tools/` folder.

## 1. The "Black Box" Principle (No Cardboard Cutouts)

Tests must evaluate the **actual behavior and outcomes** of a module, not its internal implementation.

* **DO NOT** use `unittest.mock.patch` to stub out private internal functions (e.g., `_build_pipeline()`) just to assert they were called.
* Mocking internal functions creates "cardboard cutouts"—brittle tests that pass instantly but hide fatal architectural bugs.
* **DO** inject inputs into the public interface and assert the final outputs, state changes, or graceful terminations.

## 2. Asynchronous Lifecycle Rigor

Because this project relies heavily on `asyncio` event loops, tests must explicitly verify memory safety and process teardown.

* When testing infinite loops or stream ingestions, initiate teardown using `Task.cancel()`.
* **Strict Timeout Bounding:** You must wrap the test's final teardown assertion in an `asyncio.wait_for(..., timeout=2.0)` to ensure the test fails rather than hanging infinitely if a zombie task survives.
* **WARNING - Queue Polling:** NEVER use `asyncio.wait_for()` inside production code for `queue.get()` polling, as it suffers from a known cancellation race condition in Python 3.9. Use explicit task cancellation and `asyncio.wait(..., return_when=asyncio.FIRST_COMPLETED)` instead.
* **Always assert that no zombie tasks remain:** A test is only considered passing if all background tasks spawned by the target function are cleanly awaited and destroyed during teardown.

## 3. Contextual Isolation

Tests must not rely on the global `time.time()` or global `asyncio` clocks if they are testing time-sensitive state machines (like Watchdogs or volume thresholds).

* **DO** mock local `monotonic()` clocks within the specific module being tested to prevent event-loop exhaustion.

## 4. Telemetry Isolation

Tests must never write to production or simulation telemetry files.

* Set `MARKET_OS_DISABLE_FILE_LOGGING=1` before importing application modules.
* Centralized loggers must resolve to `logging.NullHandler` during tests.
* Tests that explicitly verify file logging must use a temporary directory and close every handler during teardown.
