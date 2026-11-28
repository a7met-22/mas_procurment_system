class PipelineError(Exception):
    """Expected, safe-to-classify pipeline failure."""
    def __init__(self, code: str, stage: str, message: str):
        super().__init__(message)
        self.code = code
        self.stage = stage
        self.public_message = message


class IntegrationNotConfigured(PipelineError):
    def __init__(self, stage: str):
        super().__init__("INTEGRATION_NOT_CONFIGURED", stage,
                         f"Required integration is not configured for stage: {stage}")
