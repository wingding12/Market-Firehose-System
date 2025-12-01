"""
Sector Service for Market Firehose System.

Provides sector lookup, caching, and mapping between slugs and IDs.
"""

from datetime import datetime, timedelta
from typing import Dict, List, Optional, Tuple

import structlog
from sqlalchemy import text

from src.db.database import get_db_manager
from src.models.sector import Sector, SectorInDB

logger = structlog.get_logger(__name__)


class SectorService:
    """
    Service for sector operations.
    
    Features:
    - In-memory caching of sectors
    - Slug to ID mapping
    - Hierarchical sector lookup
    """
    
    # Cache TTL
    CACHE_TTL = timedelta(minutes=30)
    
    def __init__(self):
        """Initialize the sector service."""
        self._sectors: Dict[int, SectorInDB] = {}
        self._slug_to_id: Dict[str, int] = {}
        self._cache_expires: Optional[datetime] = None
    
    @property
    def is_cache_valid(self) -> bool:
        """Check if cache is still valid."""
        if not self._cache_expires:
            return False
        return datetime.utcnow() < self._cache_expires
    
    async def load_sectors(self, force: bool = False) -> None:
        """
        Load sectors from database into cache.
        
        Args:
            force: Force reload even if cache is valid
        """
        if self.is_cache_valid and not force:
            return
        
        db_manager = get_db_manager()
        
        async with db_manager.session() as session:
            result = await session.execute(text("""
                SELECT id, name, slug, parent_sector_id, description,
                       keywords, is_active, display_order, created_at, updated_at
                FROM sectors
                WHERE is_active = TRUE
                ORDER BY display_order, name
            """))
            
            rows = result.fetchall()
        
        self._sectors.clear()
        self._slug_to_id.clear()
        
        for row in rows:
            sector = SectorInDB(
                id=row.id,
                name=row.name,
                slug=row.slug,
                parent_sector_id=row.parent_sector_id,
                description=row.description,
                keywords=row.keywords or [],
                is_active=row.is_active,
                display_order=row.display_order,
                created_at=row.created_at,
                updated_at=row.updated_at,
            )
            self._sectors[sector.id] = sector
            self._slug_to_id[sector.slug] = sector.id
        
        self._cache_expires = datetime.utcnow() + self.CACHE_TTL
        
        logger.info(f"Loaded {len(self._sectors)} sectors into cache")
    
    async def get_by_id(self, sector_id: int) -> Optional[SectorInDB]:
        """Get sector by ID."""
        await self.load_sectors()
        return self._sectors.get(sector_id)
    
    async def get_by_slug(self, slug: str) -> Optional[SectorInDB]:
        """Get sector by slug."""
        await self.load_sectors()
        sector_id = self._slug_to_id.get(slug)
        if sector_id:
            return self._sectors.get(sector_id)
        return None
    
    async def get_id_for_slug(self, slug: str) -> Optional[int]:
        """Get sector ID for a slug."""
        await self.load_sectors()
        return self._slug_to_id.get(slug)
    
    async def get_ids_for_slugs(self, slugs: List[str]) -> List[int]:
        """Get sector IDs for multiple slugs."""
        await self.load_sectors()
        return [
            self._slug_to_id[slug]
            for slug in slugs
            if slug in self._slug_to_id
        ]
    
    async def get_all(self) -> List[SectorInDB]:
        """Get all sectors."""
        await self.load_sectors()
        return list(self._sectors.values())
    
    async def get_top_level(self) -> List[SectorInDB]:
        """Get top-level sectors (no parent)."""
        await self.load_sectors()
        return [
            sector for sector in self._sectors.values()
            if sector.parent_sector_id is None
        ]
    
    async def get_children(self, parent_id: int) -> List[SectorInDB]:
        """Get child sectors of a parent."""
        await self.load_sectors()
        return [
            sector for sector in self._sectors.values()
            if sector.parent_sector_id == parent_id
        ]
    
    async def get_tree(self) -> List[Sector]:
        """Get hierarchical sector tree."""
        await self.load_sectors()
        
        # Build tree structure
        top_level = []
        
        for sector in self._sectors.values():
            if sector.parent_sector_id is None:
                children = await self._build_subtree(sector.id)
                top_level.append(Sector(
                    **sector.model_dump(),
                    children=children,
                ))
        
        return sorted(top_level, key=lambda s: s.display_order)
    
    async def _build_subtree(self, parent_id: int) -> List[Sector]:
        """Recursively build sector subtree."""
        children = await self.get_children(parent_id)
        
        result = []
        for child in children:
            grandchildren = await self._build_subtree(child.id)
            result.append(Sector(
                **child.model_dump(),
                children=grandchildren,
            ))
        
        return sorted(result, key=lambda s: s.display_order)
    
    async def map_article_sectors(
        self,
        sector_slugs: List[str],
        confidences: Dict[str, float] = None,
    ) -> List[Tuple[int, float, bool]]:
        """
        Map sector slugs to database IDs with confidences.
        
        Args:
            sector_slugs: List of sector slugs from LLM
            confidences: Optional confidence scores per slug
        
        Returns:
            List of (sector_id, confidence, is_primary) tuples
        """
        await self.load_sectors()
        
        confidences = confidences or {}
        result = []
        
        for i, slug in enumerate(sector_slugs):
            sector_id = self._slug_to_id.get(slug)
            if sector_id:
                confidence = confidences.get(slug, 0.9)
                is_primary = (i == 0)
                result.append((sector_id, confidence, is_primary))
        
        return result
    
    def get_keywords_for_sectors(self, sector_ids: List[int]) -> List[str]:
        """Get all keywords for given sectors."""
        keywords = []
        for sector_id in sector_ids:
            sector = self._sectors.get(sector_id)
            if sector and sector.keywords:
                keywords.extend(sector.keywords)
        return list(set(keywords))


# =============================================================================
# GLOBAL INSTANCE
# =============================================================================

_sector_service: Optional[SectorService] = None


def get_sector_service() -> SectorService:
    """Get the global sector service instance."""
    global _sector_service
    if _sector_service is None:
        _sector_service = SectorService()
    return _sector_service


async def get_sector_id(slug: str) -> Optional[int]:
    """Convenience function to get sector ID."""
    service = get_sector_service()
    return await service.get_id_for_slug(slug)


async def get_sector_ids(slugs: List[str]) -> List[int]:
    """Convenience function to get multiple sector IDs."""
    service = get_sector_service()
    return await service.get_ids_for_slugs(slugs)

