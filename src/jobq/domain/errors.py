"""Errors that carry meaning across layers."""


class PermanentError(Exception):
    """Raised by a handler when retrying cannot help, for example on invalid input.

    The job is dead-lettered immediately instead of using up its remaining retries.
    Any other exception raised by a handler is treated as transient and retried.
    """
