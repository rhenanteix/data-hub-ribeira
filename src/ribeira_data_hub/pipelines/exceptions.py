class PipelineError(Exception):
    def __init__(self, message: str, pipeline_code: str = "", details: dict = None):
        super().__init__(message)
        self.pipeline_code = pipeline_code
        self.details = details or {}


class PipelineValidationError(PipelineError):
    pass


class PipelineExecutionError(PipelineError):
    pass


class PipelineConcurrencyError(PipelineError):
    pass


class PipelineNotFoundError(PipelineError):
    pass


class PipelineDisabledError(PipelineError):
    pass


class StorageError(PipelineError):
    pass


class ChecksumMismatchError(PipelineError):
    pass


class BronzeSnapshotNotFoundError(PipelineError):
    pass


class TransformationError(PipelineError):
    pass


class GoldPublicationError(PipelineError):
    pass


class FreshnessCheckError(PipelineError):
    pass


class BackfillError(PipelineError):
    pass


class ReprocessingError(PipelineError):
    pass


class ConcurrencyLockError(PipelineError):
    pass