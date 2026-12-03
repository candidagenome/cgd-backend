"""Search schema definitions for quick search endpoint."""
from __future__ import annotations

from typing import Literal, Optional
from pydantic import BaseModel


# --- Text Search Types ---

TextSearchCategory = Literal[
    "genes", "descriptions", "go_terms", "colleagues", "authors",
    "pathways", "paragraphs", "abstracts", "name_descriptions",
    "phenotypes", "notes", "external_ids", "orthologs", "literature_topics",
    "ai_predictions",
]


class SearchResultLink(BaseModel):
    """Link for a search result (used for references)."""
    name: str
    url: str
    link_type: str  # "internal" or "external"


class OrthologRelationQuick(BaseModel):
    """Represents an ortholog relationship for Quick Search display."""
    name: str  # Gene name or external ortholog name (e.g., "HOG1", "S. cerevisiae HOG1")
    organism: Optional[str] = None  # Organism name (None for external orthologs)
    source: str  # "CGOB" for internal orthologs, "SGD"/"POMBASE" etc for external
    link: Optional[str] = None  # Link to locus page (for CGD genes only)


class SearchResult(BaseModel):
    """Single search result item."""
    category: str  # "gene", "go_term", "phenotype", "reference", "orthologs"
    id: str
    name: str
    description: Optional[str] = None
    link: str
    organism: Optional[str] = None
    links: Optional[list[SearchResultLink]] = None  # Citation links for references
    # Highlighted versions with <mark> tags around matching text
    highlighted_name: Optional[str] = None
    highlighted_description: Optional[str] = None
    # For ortholog results - relationship data
    gene_name: Optional[str] = None  # Standard gene name (for orthologs category)
    related_orthologs: Optional[list[OrthologRelationQuick]] = None  # Related orthologs
    # For ortholog table view - the ortholog relationship
    ortholog_display: Optional[str] = None  # e.g., "C. albicans C1_13700W_A/ACT1 (Ortholog)"
    ortholog_organism: Optional[str] = None  # Organism of the ortholog
    ortholog_type: Optional[str] = None  # "Ortholog" or "Best Hit"
    cgd_gene_name: Optional[str] = None  # The CGD gene this ortholog maps to
    cgd_gene_id: Optional[str] = None  # The CGD gene ID


class PaginationInfo(BaseModel):
    """Pagination metadata."""
    page: int  # Current page (1-indexed)
    page_size: int  # Items per page
    total_items: int  # Total number of items
    total_pages: int  # Total number of pages
    has_next: bool  # Whether there's a next page
    has_prev: bool  # Whether there's a previous page


class SearchResponse(BaseModel):
    """Response for /api/search/quick endpoint."""
    query: str
    total_results: int
    results_by_category: dict[str, list[SearchResult]]
    # e.g., {"genes": [...], "go_terms": [...], "phenotypes": [...], "references": [...]}
    counts_by_category: Optional[dict[str, int]] = None  # Actual total counts per category


class CategorySearchResponse(BaseModel):
    """Response for category-specific search."""
    query: str
    category: str
    results: list[SearchResult]
    total_count: int
    organism_counts: Optional[dict[str, int]] = None  # Counts per organism for ALL results


class ResolveResponse(BaseModel):
    """Response for /api/search/resolve endpoint - checks for exact identifier matches."""
    query: str
    resolved: bool  # True if exact match found
    redirect_url: Optional[str] = None  # URL to redirect to if resolved
    entity_type: Optional[str] = None  # "locus", "reference", "go_term"
    entity_name: Optional[str] = None  # Display name of the matched entity
    # What the query matched: "gene_name", "systematic_name" (a feature_name, or
    # an alias shaped like one, e.g. C1_13700W), "alias", or "cgdid"
    match_type: Optional[str] = None


# --- Autocomplete/Suggestions ---

class AutocompleteSuggestion(BaseModel):
    """Single autocomplete suggestion item."""
    text: str  # Display text for the suggestion
    category: str  # "gene", "go_term", "phenotype", "reference"
    link: str  # URL to navigate to
    description: Optional[str] = None  # Optional additional context
    organism: Optional[str] = None  # Organism name (only for genes unique to one organism)
    # Highlighted versions with <mark> tags around matching text
    highlighted_text: Optional[str] = None
    highlighted_description: Optional[str] = None


class AutocompleteResponse(BaseModel):
    """Response for /api/search/autocomplete endpoint."""
    query: str
    suggestions: list[AutocompleteSuggestion]


# --- Text Search Schemas ---

class OrthologRelation(BaseModel):
    """Represents an ortholog relationship for display in relationship table."""
    name: str  # Gene name or external ortholog name (e.g., "HOG1", "S. cerevisiae HOG1")
    organism: Optional[str] = None  # Organism name (None for external orthologs)
    source: str  # "CGOB" for internal orthologs, "SGD"/"POMBASE" etc for external
    link: Optional[str] = None  # Link to locus page (for CGD genes only)


class TextSearchResult(BaseModel):
    """Single text search result item."""
    category: str
    id: str
    name: str
    description: Optional[str] = None
    link: Optional[str] = None  # Optional - some results use links array instead
    organism: Optional[str] = None
    match_context: Optional[str] = None
    links: Optional[list[SearchResultLink]] = None  # Citation links for references
    # Highlighted versions with <mark> tags around matching text
    highlighted_name: Optional[str] = None
    highlighted_description: Optional[str] = None
    # For paper_titles/abstracts - full citation text
    citation: Optional[str] = None  # Full citation: "Author (Year) Title. Journal..."
    highlighted_citation: Optional[str] = None  # Citation with search terms highlighted
    # For ortholog results - grouping and relationship data
    gene_name: Optional[str] = None  # Standard gene name (for orthologs category)
    homology_group_no: Optional[int] = None  # CGOB homology group ID for grouping
    related_orthologs: Optional[list[OrthologRelation]] = None  # Related orthologs for relationship table
    ortholog_display: Optional[str] = None  # Unique display name for AG Grid row deduplication


class TextSearchCategoryResult(BaseModel):
    """Results for a single category in text search."""
    category: str
    display_name: str
    count: int
    results: list[TextSearchResult]


class TextSearchResponse(BaseModel):
    """Response for /api/search/text endpoint."""
    query: str
    total_results: int
    categories: list[TextSearchCategoryResult]
    redirect_url: Optional[str] = None


class TextSearchCategoryPagedResponse(BaseModel):
    """Response for /api/search/text/category endpoint."""
    query: str
    category: str
    results: list[TextSearchResult]
    total_count: int
    organism_counts: Optional[dict[str, int]] = None  # Counts per organism for ALL results
