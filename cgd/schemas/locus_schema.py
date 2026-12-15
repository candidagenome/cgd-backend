from __future__ import annotations

import datetime
import typing as t
from pydantic import BaseModel, ConfigDict


class ORMSchema(BaseModel):
    model_config = ConfigDict(from_attributes=True)


# --- Alias ---

class AliasOut(BaseModel):
    alias_name: str
    alias_type: str


class AliasWithRefsOut(BaseModel):
    alias_name: str
    alias_type: str
    alias_name_with_refs: str  # alias name with reference superscripts as HTML


# --- External Link ---

class ExternalLinkOut(BaseModel):
    label: str  # Display label from web_display.label_name (e.g., "BioGRID", "FungiDB")
    url: str
    source: t.Optional[str] = None  # URL source (for reference)
    url_type: t.Optional[str] = None  # URL type (for reference)


# --- Allele ---

class AlleleOut(BaseModel):
    feature_no: int
    feature_name: str
    gene_name: t.Optional[str] = None
    dbxref_id: str


class AlleleSubfeatureOut(BaseModel):
    """Subfeature details for an allele (intron, exon, CDS, UTR, etc.)"""
    feature_type: str
    start_coord: int
    stop_coord: int
    relative_start: t.Optional[int] = None
    relative_stop: t.Optional[int] = None
    coord_version: t.Optional[datetime.datetime] = None
    seq_version: t.Optional[datetime.datetime] = None


class AlleleSequenceOut(BaseModel):
    """Sequence information for an allele"""
    seq_type: str
    seq_length: int
    source: t.Optional[str] = None
    seq_version: t.Optional[datetime.datetime] = None
    residues: t.Optional[str] = None


class AlleleLocationOut(BaseModel):
    """Location information for an allele"""
    feature_no: int
    feature_name: str
    gene_name: t.Optional[str] = None
    chromosome: t.Optional[str] = None
    start_coord: t.Optional[int] = None
    stop_coord: t.Optional[int] = None
    strand: t.Optional[str] = None
    coord_version: t.Optional[datetime.datetime] = None
    seq_version: t.Optional[datetime.datetime] = None
    subfeatures: list[AlleleSubfeatureOut] = []
    sequences: list[AlleleSequenceOut] = []


# --- Candida Ortholog (internal CGD species) ---

class CandidaOrthologOut(BaseModel):
    feature_name: str
    gene_name: t.Optional[str] = None
    organism_name: str
    dbxref_id: str


# --- Other Strain Name ---

class OtherStrainNameOut(BaseModel):
    alias_name: str
    strain_name: t.Optional[str] = None


# --- External Ortholog (non-CGD species) ---

class ExternalOrthologOut(BaseModel):
    dbxref_id: str
    description: t.Optional[str] = None
    source: str
    url: t.Optional[str] = None
    species_name: t.Optional[str] = None  # Display name like "S. cerevisiae"


class SgdOrthologOut(BaseModel):
    """The S. cerevisiae S288C (SGD) ortholog used for CGD's S. cerevisiae pages."""
    sgdid: str
    gene_name: t.Optional[str] = None
    # Candida ortholog the SGD link was taken from, when this feature has no
    # SGD dbxref of its own (e.g. C. tropicalis genes); None when direct.
    inferred_from: t.Optional[str] = None


# --- Basic Feature Info (updated with aliases and links) ---

class FeatureOut(ORMSchema):
    # --- Feature table columns (1:1) ---
    feature_no: int
    organism_no: int
    taxon_id: t.Optional[int] = None
    feature_name: str
    dbxref_id: str
    feature_type: str
    source: str
    date_created: datetime.datetime
    created_by: str

    gene_name: t.Optional[str] = None
    name_description: t.Optional[str] = None
    headline: t.Optional[str] = None

    # Extended info
    aliases: list[AliasOut] = []
    external_links: list[ExternalLinkOut] = []

    # New fields for Summary tab enhancements
    assembly_21_identifier: t.Optional[str] = None  # Assembly 19/21 ORF name
    feature_qualifier: t.Optional[str] = None  # e.g., "Verified", "Uncharacterized"
    alleles: list[AlleleOut] = []
    other_strain_names: list[OtherStrainNameOut] = []  # Systematic names in other strains
    ortholog_cluster_url: t.Optional[str] = None  # URL to CGOB ortholog cluster viewer
    candida_orthologs: list[CandidaOrthologOut] = []
    external_orthologs: list[ExternalOrthologOut] = []
    sgd_ortholog: t.Optional[SgdOrthologOut] = None
    curated_family: t.Optional[str] = None  # curated gene-family cluster label
    curated_family_note: t.Optional[str] = None  # curator note on the family
    cug_codons: t.Optional[int] = None  # Number of CUG codons
    allelic_variation: t.Optional[str] = None  # Allelic variation info

    # Related-tools gating flags for the Summary-tab action bar
    ortholog_count: int = 0  # candida + external orthologs; gates the "orthologs" link
    crispr_available: bool = False  # organism supported by the CRISPR guide designer

    # Additional Info links (from web_display with label_location='Additional Info')
    additional_info_links: list[ExternalLinkOut] = []

    # Summary notes (paragraphs) for display on Summary tab
    summary_notes: list["SummaryNoteOut"] = []
    summary_notes_last_updated: t.Optional[datetime.datetime] = None  # Most recent update date

    # References cited on this page (extracted from summary notes and REF_LINK table)
    cited_references: list["ReferenceForLocus"] = []
    literature_guide_url: t.Optional[str] = None  # URL to complete literature guide

    # Text fields with reference annotations (HTML with superscript links)
    gene_name_with_refs: t.Optional[str] = None
    headline_with_refs: t.Optional[str] = None
    name_description_with_refs: t.Optional[str] = None
    aliases_with_refs: list["AliasWithRefsOut"] = []

    # AI-predicted annotations (shown apart from the curated description, marked as AI-generated)
    ai_annotations: list["AiAnnotationOut"] = []


# --- AI-predicted annotations (scripts/ai_annotations/load_ai_annotations.py) ---

class AiEvidenceOut(BaseModel):
    type: t.Optional[str] = None  # e.g. sequence_alignment, motif_match, literature
    source: t.Optional[str] = None  # free text from the AI system, e.g. "MMseqs2 (Swiss-Prot)"
    source_id: t.Optional[str] = None  # e.g. a UniProt accession, Pfam ID, GO ID or PubMed ID
    description: t.Optional[str] = None


class AiClaimOut(BaseModel):
    number: t.Optional[int] = None
    type: t.Optional[str] = None  # e.g. gene_identity, domain, function, localization
    confidence: t.Optional[float] = None
    statement: t.Optional[str] = None
    evidence: list[AiEvidenceOut] = []


class AiAnnotationOut(BaseModel):
    set_id: str
    method: str  # the AI system, e.g. Sequora
    method_url: t.Optional[str] = None  # its public page, e.g. https://sequora.bio/
    generated: t.Optional[str] = None  # when the predictions were made, e.g. 2026-12
    accession: t.Optional[str] = None  # protein accession the prediction was made from
    annotation: str
    confidence: t.Optional[float] = None  # mean confidence over the claims
    claims: list[AiClaimOut] = []


class LocusByOrganismResponse(BaseModel):
    """
    {
      "results": {
        "Candida albicans": { ...FeatureOut... },
        "Candida glabrata": { ...FeatureOut... },
        ...
      },
      "query_organism": "Candida auris B8441"  // organism of the searched gene
    }
    """
    results: dict[str, FeatureOut]
    query_organism: t.Optional[str] = None  # organism that the queried gene belongs to
    # Set when the queried identifier belongs to a soft-retired feature (e.g. an
    # ORF merged into another gene) that resolves to a current survivor; the
    # frontend redirects to this canonical feature_name. None for normal lookups.
    canonical_feature_name: t.Optional[str] = None


# --- Sequence Info ---

class SubfeatureOut(BaseModel):
    """Subfeature details (intron, exon, CDS, UTR, etc.)"""
    feature_type: str  # e.g., "Intron", "CDS", "five_prime_UTR"
    start_coord: int  # Chromosomal start
    stop_coord: int  # Chromosomal stop
    relative_start: t.Optional[int] = None  # Relative to gene start
    relative_stop: t.Optional[int] = None  # Relative to gene start
    coord_version: t.Optional[datetime.datetime] = None
    seq_version: t.Optional[datetime.datetime] = None


class SequenceLocationOut(BaseModel):
    chromosome: t.Optional[str] = None
    start_coord: int
    stop_coord: int
    strand: str
    is_current: bool
    coord_version: t.Optional[datetime.datetime] = None
    seq_version: t.Optional[datetime.datetime] = None
    source: t.Optional[str] = None  # Assembly source


class SequenceOut(BaseModel):
    seq_type: str
    seq_length: int
    source: str
    seq_version: datetime.datetime
    is_current: bool
    residues: t.Optional[str] = None  # Can be omitted for large sequences


class SequenceResourceItem(BaseModel):
    """Single item in a sequence resource pulldown menu"""
    label: str
    url: str


class SequenceResources(BaseModel):
    """Resource pulldown menus for sequence tools"""
    retrieve_sequences: list[SequenceResourceItem] = []
    sequence_analysis_tools: list[SequenceResourceItem] = []
    maps_displays: list[SequenceResourceItem] = []


class JBrowseInfo(BaseModel):
    """JBrowse embedded viewer information"""
    embed_url: str  # URL for embedded iframe
    full_url: str  # URL for full JBrowse view
    feature_name: str
    chromosome: str
    start_coord: int
    stop_coord: int


class SequenceDetailsForOrganism(BaseModel):
    locus_display_name: str
    feature_name: str  # Systematic name (e.g., B9J08_001448) for sequence API calls
    taxon_id: int
    locations: list[SequenceLocationOut] = []
    sequences: list[SequenceOut] = []
    subfeatures: list[SubfeatureOut] = []  # Introns, exons, CDS, etc.
    sequence_resources: t.Optional[SequenceResources] = None  # Pulldown menus
    allele_locations: list[AlleleLocationOut] = []  # Location info for alleles
    jbrowse_info: t.Optional[JBrowseInfo] = None  # JBrowse embedded viewer info


class SequenceDetailsResponse(BaseModel):
    results: dict[str, SequenceDetailsForOrganism]


# --- References ---

class CitationLinkForLocus(BaseModel):
    """Link associated with a citation (PubMed, Full Text, etc.)"""
    name: str  # Display name: "CGD Paper", "PubMed", etc.
    url: str   # The actual URL
    link_type: str  # "internal" or "external"


class ReferenceForLocus(BaseModel):
    reference_no: int
    pubmed: t.Optional[int] = None
    dbxref_id: t.Optional[str] = None
    citation: str
    title: t.Optional[str] = None
    year: int
    links: list[CitationLinkForLocus] = []  # Citation links (CGD Paper, PubMed, etc.)
    topics: list[str] = []  # Literature topics (Gene Ontology, Phenotype, etc.)
    other_genes: list[str] = []  # Other genes addressed in this reference


class LiteratureTopicOut(BaseModel):
    """A literature topic with its count for this locus"""
    topic_name: str
    count: int


class LiteratureTopicGroupOut(BaseModel):
    """A group of literature topics"""
    group_name: str
    topics: list[LiteratureTopicOut] = []


class ReferencesForOrganism(BaseModel):
    locus_display_name: str
    taxon_id: int
    references: list[ReferenceForLocus] = []
    topic_groups: list[LiteratureTopicGroupOut] = []  # Topics organized by group
    last_curated_date: t.Optional[datetime.datetime] = None
    last_pubmed_search_date: t.Optional[datetime.datetime] = None


class LocusReferencesResponse(BaseModel):
    results: dict[str, ReferencesForOrganism]


# --- Summary Notes ---

class SummaryNoteOut(BaseModel):
    paragraph_no: int
    paragraph_text: str
    paragraph_order: int
    date_edited: datetime.datetime


class SummaryNotesForOrganism(BaseModel):
    locus_display_name: str
    taxon_id: int
    summary_notes: list[SummaryNoteOut] = []


class LocusSummaryNotesResponse(BaseModel):
    results: dict[str, SummaryNotesForOrganism]


# --- Locus History ---

class CitationLinkForHistory(BaseModel):
    """Link associated with a citation (PubMed, Full Text, etc.)"""
    name: str  # Display name: "CGD Paper", "PubMed", "Full Text", etc.
    url: str   # The actual URL
    link_type: str  # "internal" or "external"


class ReferenceOutForHistory(BaseModel):
    """Reference citation for history display"""
    reference_no: int
    dbxref_id: str
    citation: str  # Full citation text
    formatted_citation: str  # "FirstAuthor et al" format
    display_name: t.Optional[str] = None  # Display name for frontend (full citation)
    link: t.Optional[str] = None  # URL link to reference
    pubmed: t.Optional[int] = None  # PubMed ID for linking to PubMed
    journal_name: t.Optional[str] = None  # Journal name for citation formatting
    links: list[CitationLinkForHistory] = []  # Citation links (CGD Paper, PubMed, Full Text, etc.)


class ContactOut(BaseModel):
    """Contact person for gene reservation"""
    colleague_no: int
    first_name: str
    last_name: str


class ReservedNameInfoOut(BaseModel):
    """Reserved name information"""
    reserved_name: str
    contacts: list[ContactOut] = []
    reservation_date: t.Optional[datetime.datetime] = None
    expiration_date: t.Optional[datetime.datetime] = None
    references: list[ReferenceOutForHistory] = []


class StandardNameInfoOut(BaseModel):
    """Standard name information"""
    standard_name: str
    date_standardized: t.Optional[datetime.datetime] = None
    references: list[ReferenceOutForHistory] = []


class AliasNameInfoOut(BaseModel):
    """Alias name with references"""
    alias_name: str
    references: list[ReferenceOutForHistory] = []


class NomenclatureHistoryOut(BaseModel):
    """Nomenclature history section"""
    reserved_name_info: t.Optional[ReservedNameInfoOut] = None
    standard_name_info: t.Optional[StandardNameInfoOut] = None
    alias_names: list[AliasNameInfoOut] = []


class NoteWithReferencesOut(BaseModel):
    """A single note with its references"""
    date: datetime.datetime
    note: str
    references: list[ReferenceOutForHistory] = []


class NoteCategoryOut(BaseModel):
    """Notes grouped by category"""
    category: str
    notes: list[NoteWithReferencesOut] = []


class HistoryEventOut(BaseModel):
    event_type: str
    date: datetime.datetime
    note: t.Optional[str] = None


# New schema to match frontend expectations
class NomenclatureNameWithRef(BaseModel):
    """Name with reference for nomenclature history (frontend format)"""
    name: str
    reference: t.Optional[ReferenceOutForHistory] = None


class NomenclatureOut(BaseModel):
    """Nomenclature history in frontend-expected format"""
    standard: list[NomenclatureNameWithRef] = []
    aliases: list[NomenclatureNameWithRef] = []


class LocusHistoryForOrganism(BaseModel):
    locus_display_name: str
    taxon_id: int
    nomenclature: t.Optional[NomenclatureOut] = None  # New format for frontend
    nomenclature_history: t.Optional[NomenclatureHistoryOut] = None  # Legacy format
    note_categories: list[NoteCategoryOut] = []
    sequence_annotation_notes: list[HistoryEventOut] = []  # Notes matching frontend
    curation_notes: list[HistoryEventOut] = []  # Notes matching frontend
    history: list[HistoryEventOut] = []  # Keep for backwards compatibility


class LocusHistoryResponse(BaseModel):
    results: dict[str, LocusHistoryForOrganism]


# --- Ortholog Organisms ---

class OrthologOrganismOut(BaseModel):
    """An organism that has an ortholog for a given gene"""
    organism: str  # Full organism name (e.g., "Candida glabrata CBS138")
    feature_name: str  # Feature name for navigation (e.g., "CAGL0K12694g")
    gene_name: t.Optional[str] = None  # Standard gene name, when the gene has one (e.g., "ACT1")


class OrthologOrganismsResponse(BaseModel):
    """Response containing list of organisms with orthologs for a gene"""
    organisms: list[OrthologOrganismOut] = []
