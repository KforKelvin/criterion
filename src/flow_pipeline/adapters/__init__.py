from .base import Adapter, PipelineConfig, SourceFormatError
from .quorum import QuorumAdapter
from .tallgrass import TallgrassFileAdapter

# Adapter name (as used in PipelineConfig.adapter) -> class.
ADAPTERS: dict[str, type[Adapter]] = {
    "quorum": QuorumAdapter,
    "tallgrass_file": TallgrassFileAdapter,
}

__all__ = ["ADAPTERS", "Adapter", "PipelineConfig", "SourceFormatError"]
