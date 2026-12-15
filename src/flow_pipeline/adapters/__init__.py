from .base import Adapter, PipelineConfig, SourceFormatError
from .quorum import QuorumAdapter

# Adapter name (as used in PipelineConfig.adapter) -> class.
ADAPTERS: dict[str, type[Adapter]] = {
    "quorum": QuorumAdapter,
}

__all__ = ["ADAPTERS", "Adapter", "PipelineConfig", "SourceFormatError"]
