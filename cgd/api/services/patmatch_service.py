"""
Pattern Match Service - handles pattern/motif searching in sequences.

Uses nrgrep_coords binary for efficient fuzzy pattern matching,
with Python regex fallback when binary is unavailable.
"""
from __future__ import annotations

import dataclasses
import os
import re
import subprocess
import tempfile
import logging
from collections import Counter
from typing import Optional, List, Dict, Tuple

from sqlalchemy.orm import Session
from sqlalchemy import func

from cgd.core.patmatch_config import (
    NRGREP_BINARY,
    PATMATCH_DATASETS,
    PatternType,
    DatasetConfig,
    get_available_datasets,
    get_dataset_config,
    convert_pattern_for_nrgrep,
    get_reverse_complement,
    IUPAC_DNA,
    IUPAC_PROTEIN,
)
from cgd.schemas.patmatch_schema import (
    PatternType as SchemaPatternType,
    StrandOption,
    PatmatchSearchRequest,
    PatmatchSearchResult,
    PatmatchSearchResponse,
    PatmatchHit,
    DatasetInfo,
    PatmatchConfigResponse,
)
from cgd.models.locus_model import Feature
from cgd.models.models import FeatRelationship

logger = logging.getLogger(__name__)


def _strip_allele_suffix(seq_name: str) -> str:
    """
    Strip allele suffix (_A or _B) from a sequence name to get base ORF name.

    C. albicans is diploid, so sequences have allele suffixes like:
    - CR_08640C_B -> CR_08640C
    - C1_08940C_A -> C1_08940C

    Args:
        seq_name: Sequence name potentially with allele suffix

    Returns:
        Base ORF name without allele suffix
    """
    if seq_name and len(seq_name) >= 2:
        if seq_name[-2:] in ('_A', '_B', '_a', '_b'):
            return seq_name[:-2]
    return seq_name


def _lookup_feature_details(
    db: Session, feature_names: List[str]
) -> Dict[str, Dict[str, str]]:
    """
    Look up feature details (gene name, orf19 identifier) for a list of feature names.

    Args:
        db: Database session
        feature_names: List of systematic feature names (e.g., "CR_05010W_A")

    Returns:
        Dict mapping feature_name to dict with keys: gene_name, orf19_id
    """
    if not feature_names or db is None:
        return {}

    details = {}
    feature_no_to_name = {}  # Map feature_no to feature_name for alias lookup

    try:
        # Oracle has a 1000-item limit on IN clauses, so batch the queries
        batch_size = 900  # Use 900 to be safe
        upper_names = [fn.upper() for fn in feature_names]

        for i in range(0, len(upper_names), batch_size):
            batch = upper_names[i:i + batch_size]
            features = (
                db.query(Feature.feature_no, Feature.feature_name, Feature.gene_name)
                .filter(func.upper(Feature.feature_name).in_(batch))
                .all()
            )

            for feature_no, feature_name, gene_name in features:
                details[feature_name.upper()] = {
                    "gene_name": gene_name or "",
                    # A21 features are their own Assembly 19/21 identifier
                    "orf19_id": feature_name if feature_name.lower().startswith("orf19.") else "",
                }
                feature_no_to_name[feature_no] = feature_name.upper()

        # Look up Assembly 19/21 identifiers via the 'Assembly 21 Primary
        # Allele' relationship (child = A21 feature, parent = A22 feature) --
        # the same source the batch download uses. orf19.* aliases are NOT
        # reliable here: most A22 features also carry an allele-specific
        # orf19.9xxx alias, so "first alias found" often disagrees with the
        # primary identifier.
        if feature_no_to_name:
            feature_nos = list(feature_no_to_name.keys())
            for i in range(0, len(feature_nos), batch_size):
                batch = feature_nos[i:i + batch_size]
                rels = (
                    db.query(
                        FeatRelationship.parent_feature_no,
                        FeatRelationship.child_feature_no,
                    )
                    .filter(
                        FeatRelationship.parent_feature_no.in_(batch),
                        FeatRelationship.relationship_type == 'Assembly 21 Primary Allele',
                        FeatRelationship.rank == 3,
                    )
                    .all()
                )
                child_to_parent = {child: parent for parent, child in rels}
                if not child_to_parent:
                    continue
                a21_features = (
                    db.query(Feature.feature_no, Feature.feature_name)
                    .filter(Feature.feature_no.in_(list(child_to_parent.keys())))
                    .all()
                )
                for child_no, a21_name in a21_features:
                    fname = feature_no_to_name.get(child_to_parent[child_no])
                    if fname and fname in details and not details[fname]["orf19_id"]:
                        details[fname]["orf19_id"] = a21_name

    except Exception as e:
        logger.warning(f"Failed to look up feature details: {e}")

    return details


def _extract_chromosome_name(seq_name: str) -> str:
    """
    Extract chromosome name from a sequence name.

    C. albicans sequence names follow patterns like:
    - CR_02210W_A -> ChrR (CR = ChrR)
    - C1_08940C_A -> Chr1 (C1 = Chr1)
    - C2_... -> Chr2

    Args:
        seq_name: Sequence name like CR_02210W_A

    Returns:
        Chromosome name like "ChrR" or "Chr1"
    """
    if not seq_name:
        return ""

    # Get the prefix before first underscore
    parts = seq_name.split('_')
    if not parts:
        return ""

    prefix = parts[0].upper()

    # Map prefix to chromosome name
    # CR -> ChrR, C1 -> Chr1, C2 -> Chr2, etc.
    if prefix == "CR":
        return "ChrR"
    elif prefix.startswith("C") and len(prefix) >= 2:
        # C1, C2, C3, C4, C5, C6, C7 -> Chr1, Chr2, etc.
        chr_num = prefix[1:]
        if chr_num.isdigit():
            return f"Chr{chr_num}"

    # Return prefix as-is if we can't map it
    return prefix


def _lookup_gene_names(db: Session, feature_names: List[str]) -> Dict[str, str]:
    """
    Look up gene names (standard names) for a list of feature names.

    This is a backwards-compatible wrapper around _lookup_feature_details.

    Args:
        db: Database session
        feature_names: List of systematic feature names (e.g., "CR_05010W_A")

    Returns:
        Dict mapping feature_name to gene_name (empty string if no gene name)
    """
    details = _lookup_feature_details(db, feature_names)
    return {k: v["gene_name"] for k, v in details.items()}


def _check_binary_available() -> bool:
    """Check if nrgrep_coords binary is available and executable."""
    return os.path.isfile(NRGREP_BINARY) and os.access(NRGREP_BINARY, os.X_OK)


def _build_mismatch_option(mismatches: int, insertions: int, deletions: int) -> str:
    """
    Build the mismatch option string for nrgrep_coords.

    nrgrep_coords uses -k option for fuzzy matching:
    - -k 0 = exact match
    - -k N = allow up to N total errors (substitutions + insertions + deletions)
    """
    # nrgrep_coords -k option allows total errors
    total_errors = mismatches + insertions + deletions
    return str(total_errors)


def _parse_nrgrep_output(
    output: str,
    fasta_index: Dict[int, str],
    file_offsets: List[int],
) -> List[Tuple[str, int, int, str, str]]:
    """
    Parse nrgrep_coords output.

    nrgrep_coords output format: [start, end: matched_sequence]

    Returns list of (seq_name, start, end, strand, matched_seq) tuples.
    """
    hits = []

    for line in output.strip().split('\n'):
        if not line or not line.startswith('['):
            continue

        # Parse: [start, end: matched_sequence]
        # Remove brackets and parse
        line = line.strip()
        line = re.sub(r'[\[\]:,]', ' ', line)
        parts = line.split()

        if len(parts) < 3:
            continue

        try:
            global_start = int(parts[0])
            global_end = int(parts[1])
            matched_seq = parts[2] if len(parts) > 2 else ""

            # Find which sequence this hit is in using file offsets
            seq_offset = _find_sequence_offset(global_start, file_offsets)
            seq_name = fasta_index.get(seq_offset, "unknown")

            # Convert to local coordinates
            local_start = global_start - seq_offset + 1
            local_end = global_end - seq_offset

            hits.append((seq_name, local_start, local_end, "W", matched_seq))
        except (ValueError, IndexError) as e:
            logger.warning(f"Failed to parse nrgrep output line: {line}, error: {e}")
            continue

    return hits


def _find_sequence_offset(position: int, offsets: List[int]) -> int:
    """
    Find the sequence offset for a given global position using binary search.

    Returns the largest offset that is <= position, which identifies which
    sequence the position belongs to.
    """
    if not offsets:
        return 0

    low = 0
    high = len(offsets) - 1

    while high > low:
        middle = (low + high) // 2
        if offsets[middle] == position:
            return position
        elif high - low == 1:
            # Only two elements left - pick the right one
            if position >= offsets[high]:
                return offsets[high]
            else:
                return offsets[low]
        elif offsets[middle] < position:
            low = middle
        else:
            high = middle - 1

    return offsets[low]


def _generate_fasta_index(fasta_file: str) -> Tuple[Dict[int, str], List[int]]:
    """
    Generate an index of sequence names and their offsets in a concatenated
    sequence view (no headers, no newlines).

    Returns: (offset_to_name dict, sorted list of offsets)

    The offsets represent positions in a hypothetical file where all sequences
    are concatenated together without headers or newlines.
    """
    index = {}
    offsets = []
    current_offset = 0
    current_name = None

    try:
        with open(fasta_file, 'r') as f:
            for line in f:
                if line.startswith('>'):
                    # New sequence
                    name = line[1:].split()[0].strip()
                    index[current_offset] = name
                    offsets.append(current_offset)
                    current_name = name
                else:
                    # Sequence data - add to offset (count only sequence chars)
                    current_offset += len(line.strip())
    except IOError as e:
        logger.error(f"Failed to read FASTA file {fasta_file}: {e}")

    return index, sorted(offsets)


def _create_clean_sequence_file(fasta_file: str) -> Tuple[str, Dict[int, str], List[int], int, int]:
    """
    Create a temporary file with sequences concatenated (no headers, no newlines).

    This allows nrgrep_coords to return positions that directly correspond
    to the index offsets.

    Returns: (temp_file_path, offset_to_name dict, sorted list of offsets,
              sequences_count, total_residues)
    """
    index = {}
    offsets = []
    current_offset = 0
    current_name = None
    sequences_count = 0
    total_residues = 0

    # Create temp file
    fd, temp_path = tempfile.mkstemp(suffix='.seq')

    try:
        with os.fdopen(fd, 'w') as temp_f:
            with open(fasta_file, 'r') as f:
                for line in f:
                    if line.startswith('>'):
                        # New sequence - record the offset
                        name = line[1:].split()[0].strip()
                        index[current_offset] = name
                        offsets.append(current_offset)
                        current_name = name
                        sequences_count += 1
                    else:
                        # Write sequence data without newlines
                        seq_data = line.strip()
                        if seq_data:
                            temp_f.write(seq_data)
                            current_offset += len(seq_data)
                            total_residues += len(seq_data)
    except IOError as e:
        logger.error(f"Failed to create clean sequence file: {e}")
        # Clean up temp file on error
        if os.path.exists(temp_path):
            os.unlink(temp_path)
        raise

    return temp_path, index, sorted(offsets), sequences_count, total_residues


def _run_nrgrep_search(
    pattern: str,
    fasta_file: str,
    mismatches: int = 0,
    insertions: int = 0,
    deletions: int = 0,
    max_results: int = 1000,
) -> Tuple[List[Tuple[str, int, int, str, str]], int, int, int]:
    """
    Run pattern search using nrgrep_coords binary.

    Creates a temporary clean sequence file (no headers, no newlines) so that
    nrgrep_coords returns positions that directly map to sequence offsets.

    Returns: (list of (seq_name, start, end, strand, matched_seq) tuples,
              total_count, sequences_searched, total_residues)
    """
    if not _check_binary_available():
        raise RuntimeError("nrgrep_coords binary not available")

    if not os.path.exists(fasta_file):
        raise FileNotFoundError(f"FASTA file not found: {fasta_file}")

    # Create clean sequence file (no headers, no newlines) and index
    temp_file = None
    sequences_searched = 0
    total_residues = 0
    try:
        temp_file, fasta_index, file_offsets, sequences_searched, total_residues = \
            _create_clean_sequence_file(fasta_file)

        # Build mismatch option
        k_option = _build_mismatch_option(mismatches, insertions, deletions)

        # Build command
        # nrgrep_coords options:
        # -i: case insensitive
        # -k N: allow up to N errors
        # -b SIZE: buffer size
        cmd = [
            NRGREP_BINARY,
            '-i',  # case insensitive
            '-k', k_option,
            '-b', '1600000',  # buffer size
            pattern,
            temp_file  # Search the clean file, not the original FASTA
        ]

        logger.debug(f"Running nrgrep: {' '.join(cmd)}")

        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=300,  # 5 minute timeout
        )

        if result.returncode != 0 and result.stderr:
            logger.warning(f"nrgrep stderr: {result.stderr}")

        # Parse output
        hits = _parse_nrgrep_output(result.stdout, fasta_index, file_offsets)

        # Track actual total before limiting
        actual_total = len(hits)

        # Limit results
        if len(hits) > max_results:
            hits = hits[:max_results]

        return hits, actual_total, sequences_searched, total_residues

    except subprocess.TimeoutExpired:
        raise RuntimeError("Pattern search timed out")
    except Exception as e:
        raise RuntimeError(f"Pattern search failed: {e}")
    finally:
        # Clean up temporary file
        if temp_file and os.path.exists(temp_file):
            try:
                os.unlink(temp_file)
            except OSError:
                pass  # Best effort cleanup


def _run_python_search(
    pattern: str,
    fasta_file: str,
    pattern_type: PatternType,
    strand: StrandOption,
    max_results: int = 1000,
) -> Tuple[List[Tuple[str, int, int, str, str]], int, int, int]:
    """
    Run pattern search using Python regex (fallback).

    Returns: (hits, sequences_searched, total_residues, actual_total_hits)
    """
    hits = []
    sequences_searched = 0
    total_residues = 0
    actual_total_hits = 0

    # Build regex pattern
    iupac_map = IUPAC_DNA if pattern_type == PatternType.DNA else IUPAC_PROTEIN
    regex_parts = []
    for char in pattern.upper():
        if char in iupac_map:
            regex_parts.append(iupac_map[char])
        elif char == '.':
            regex_parts.append('.' if pattern_type == PatternType.PROTEIN else '[ACGT]')
        else:
            regex_parts.append(re.escape(char))

    try:
        regex_pattern = re.compile(''.join(regex_parts), re.IGNORECASE)
    except re.error as e:
        raise ValueError(f"Invalid pattern: {e}")

    # Read and search FASTA file
    try:
        with open(fasta_file, 'r') as f:
            current_name = None
            current_seq = []

            for line in f:
                line = line.strip()
                if line.startswith('>'):
                    # Process previous sequence
                    if current_name and current_seq:
                        seq = ''.join(current_seq)
                        sequences_searched += 1
                        total_residues += len(seq)
                        seq_hits = _search_sequence_regex(
                            current_name, seq, regex_pattern,
                            strand, pattern_type
                        )
                        actual_total_hits += len(seq_hits)
                        # Only add to hits list if under max_results
                        if len(hits) < max_results:
                            remaining = max_results - len(hits)
                            hits.extend(seq_hits[:remaining])

                    # Start new sequence
                    current_name = line[1:].split()[0]
                    current_seq = []
                else:
                    current_seq.append(line)

            # Process last sequence
            if current_name and current_seq:
                seq = ''.join(current_seq)
                sequences_searched += 1
                total_residues += len(seq)
                seq_hits = _search_sequence_regex(
                    current_name, seq, regex_pattern,
                    strand, pattern_type
                )
                actual_total_hits += len(seq_hits)
                if len(hits) < max_results:
                    remaining = max_results - len(hits)
                    hits.extend(seq_hits[:remaining])

    except IOError as e:
        raise RuntimeError(f"Failed to read FASTA file: {e}")

    return hits[:max_results], sequences_searched, total_residues, actual_total_hits


def _search_sequence_regex(
    seq_name: str,
    sequence: str,
    regex_pattern: re.Pattern,
    strand: StrandOption,
    pattern_type: PatternType,
) -> List[Tuple[str, int, int, str, str]]:
    """Search a single sequence with regex pattern."""
    hits = []

    # Search Watson strand
    if strand in [StrandOption.BOTH, StrandOption.WATSON]:
        for match in regex_pattern.finditer(sequence):
            start = match.start() + 1  # 1-based
            end = match.end()
            matched_seq = match.group()
            hits.append((seq_name, start, end, "W", matched_seq))

    # Search Crick strand (DNA only)
    if pattern_type == PatternType.DNA and strand in [StrandOption.BOTH, StrandOption.CRICK]:
        rev_seq = get_reverse_complement(sequence)
        seq_len = len(sequence)

        for match in regex_pattern.finditer(rev_seq):
            # Convert to Watson coordinates
            rev_start = match.start()
            rev_end = match.end()
            start = seq_len - rev_end + 1
            end = seq_len - rev_start
            matched_seq = match.group()
            hits.append((seq_name, start, end, "C", matched_seq))

    return hits


def _load_sequences_for_context(
    fasta_file: str,
    seq_names: set,
) -> Dict[str, str]:
    """
    Load sequences from FASTA file for the given sequence names.

    Only loads sequences that are needed, reading the file once.
    Returns: dict mapping seq_name to sequence string
    """
    sequences = {}
    try:
        with open(fasta_file, 'r') as f:
            current_name = None
            current_seq = []

            for line in f:
                line = line.strip()
                if line.startswith('>'):
                    # Save previous sequence if it was needed
                    if current_name and current_name in seq_names and current_seq:
                        sequences[current_name] = ''.join(current_seq)
                        # Early exit if we have all sequences
                        if len(sequences) == len(seq_names):
                            return sequences

                    current_name = line[1:].split()[0]
                    current_seq = [] if current_name in seq_names else None
                elif current_seq is not None:
                    current_seq.append(line)

            # Don't forget the last sequence
            if current_name and current_name in seq_names and current_seq:
                sequences[current_name] = ''.join(current_seq)

    except IOError as e:
        logger.warning(f"Failed to read FASTA for context: {e}")

    return sequences


def _get_context_from_sequence(
    sequence: str,
    start: int,
    end: int,
    context_size: int = 20,
) -> Tuple[str, str]:
    """Extract context before and after a match from a sequence."""
    ctx_start = max(0, start - 1 - context_size)
    ctx_end = min(len(sequence), end + context_size)
    return (
        sequence[ctx_start:start - 1],
        sequence[end:ctx_end]
    )


def _get_hit_context(
    fasta_file: str,
    seq_name: str,
    start: int,
    end: int,
    context_size: int = 20,
) -> Tuple[str, str]:
    """
    Get context around a hit (for display).
    Note: For batch operations, use _load_sequences_for_context instead.

    Returns: (context_before, context_after)
    """
    sequences = _load_sequences_for_context(fasta_file, {seq_name})
    if seq_name in sequences:
        return _get_context_from_sequence(sequences[seq_name], start, end, context_size)
    return ("", "")


def get_patmatch_config() -> PatmatchConfigResponse:
    """Get pattern match configuration options."""
    datasets = []

    for config in get_available_datasets():
        datasets.append(DatasetInfo(
            name=config.name,
            display_name=config.display_name,
            description=config.description,
            pattern_type=SchemaPatternType(config.pattern_type.value),
        ))

    return PatmatchConfigResponse(
        datasets=datasets,
        max_pattern_length=100,
        max_mismatches=3,
        max_insertions=3,
        max_deletions=3,
    )


def get_datasets_for_type(pattern_type: SchemaPatternType) -> List[DatasetInfo]:
    """Get datasets compatible with a pattern type."""
    config_type = PatternType(pattern_type.value)
    datasets = []

    for config in get_available_datasets(config_type):
        datasets.append(DatasetInfo(
            name=config.name,
            display_name=config.display_name,
            description=config.description,
            pattern_type=pattern_type,
        ))

    return datasets


def run_patmatch_search(
    db,  # Not used when reading from files, kept for API compatibility
    request: PatmatchSearchRequest,
) -> PatmatchSearchResponse:
    """
    Run a pattern match search.

    Uses nrgrep_coords binary if available, otherwise falls back to Python regex.
    """
    # Validate pattern
    pattern = request.pattern.strip().upper()
    if not pattern:
        return PatmatchSearchResponse(
            success=False,
            error="Pattern is required",
        )

    # Get dataset configuration
    # Dataset is now a string - either a config key or legacy enum value
    dataset_key = _map_dataset_to_config_key(request.dataset)
    dataset_config = get_dataset_config(dataset_key)

    if not dataset_config:
        return PatmatchSearchResponse(
            success=False,
            error=f"Unknown dataset: {request.dataset}",
        )

    # Check if FASTA file exists
    if not os.path.exists(dataset_config.fasta_file):
        return PatmatchSearchResponse(
            success=False,
            error=f"Dataset file not available: {dataset_config.display_name}",
        )

    subset_file = None
    if request.feature_names:
        subset_file, kept = _subset_fasta(dataset_config.fasta_file, request.feature_names)
        if not kept:
            os.unlink(subset_file)
            return PatmatchSearchResponse(
                success=False,
                error=f"None of the genes are in the dataset {dataset_config.display_name}",
            )
        dataset_config = dataclasses.replace(
            dataset_config,
            fasta_file=subset_file,
            display_name=f"{dataset_config.display_name} ({kept} sequences of the gene list)",
        )

    try:
        return _search_dataset(db, request, pattern, dataset_config)
    finally:
        if subset_file and os.path.exists(subset_file):
            os.unlink(subset_file)


def _allele_base(name: str) -> str:
    """A sequence or gene name without a C. albicans _A/_B allele suffix, upper case."""
    name = name.strip().upper()
    return name[:-2] if name.endswith(("_A", "_B")) else name


def _subset_fasta(fasta_file: str, feature_names: List[str]) -> Tuple[str, int]:
    """
    Write the records of fasta_file whose name is one of feature_names (either
    C. albicans allele) to a temporary FASTA file.

    Returns: (temp file path, number of records written); the caller removes the file.
    """
    wanted = {_allele_base(n) for n in feature_names if n.strip()}
    fd, path = tempfile.mkstemp(suffix='.fasta')
    kept = 0
    keep = False
    with os.fdopen(fd, 'w') as out, open(fasta_file, 'r') as f:
        for line in f:
            if line.startswith('>'):
                header = line[1:].split()
                keep = bool(header) and _allele_base(header[0]) in wanted
                kept += keep
            if keep:
                out.write(line)
    return path, kept


def _search_dataset(
    db,
    request: PatmatchSearchRequest,
    pattern: str,
    dataset_config: DatasetConfig,
) -> PatmatchSearchResponse:
    """Search one dataset (or a gene list's part of it) for the pattern."""
    # Validate pattern type matches dataset
    expected_type = SchemaPatternType(dataset_config.pattern_type.value)
    if expected_type != request.pattern_type:
        return PatmatchSearchResponse(
            success=False,
            error=f"Dataset '{dataset_config.display_name}' requires {expected_type.value} patterns",
        )

    # Convert pattern type
    config_pattern_type = PatternType(request.pattern_type.value)

    # Use binary search when available (works for both exact and fuzzy matches)
    # Fall back to Python regex only when binary is unavailable
    use_binary = _check_binary_available()

    actual_total_hits = 0

    # Use a higher internal limit to ensure we capture both A and B alleles
    # before sorting. We sort by sequence name to group alleles together,
    # then apply the user's max_results limit.
    internal_limit = max(request.max_results * 2, 10000)

    try:
        if use_binary:
            # Convert pattern for nrgrep
            nrgrep_pattern = convert_pattern_for_nrgrep(
                pattern, config_pattern_type,
                request.max_mismatches,
                request.max_insertions,
                request.max_deletions,
            )

            # Run Watson strand search with higher internal limit
            hits, watson_total, sequences_searched, total_residues = _run_nrgrep_search(
                nrgrep_pattern,
                dataset_config.fasta_file,
                request.max_mismatches,
                request.max_insertions,
                request.max_deletions,
                internal_limit,
            )
            actual_total_hits = watson_total

            # For Crick strand, run with reverse complement pattern
            if (config_pattern_type == PatternType.DNA and
                    request.strand in [StrandOption.BOTH, StrandOption.CRICK]):
                rc_pattern = get_reverse_complement(nrgrep_pattern)
                crick_hits, crick_total, _, _ = _run_nrgrep_search(
                    rc_pattern,
                    dataset_config.fasta_file,
                    request.max_mismatches,
                    request.max_insertions,
                    request.max_deletions,
                    internal_limit,
                )
                actual_total_hits += crick_total
                # Mark as Crick strand hits
                crick_hits = [(n, s, e, "C", m) for n, s, e, _, m in crick_hits]
                hits.extend(crick_hits)

            # Filter by strand if needed and adjust actual_total_hits
            if request.strand == StrandOption.WATSON:
                hits = [(n, s, e, st, m) for n, s, e, st, m in hits if st == "W"]
                actual_total_hits = watson_total
            elif request.strand == StrandOption.CRICK:
                hits = [(n, s, e, st, m) for n, s, e, st, m in hits if st == "C"]
                # actual_total_hits was set to watson + crick, but we only want crick
                actual_total_hits = actual_total_hits - watson_total

        else:
            # Use Python regex (no fuzzy matching support)
            # Use internal_limit to capture more hits before sorting
            hits, sequences_searched, total_residues, actual_total_hits = _run_python_search(
                pattern,
                dataset_config.fasta_file,
                config_pattern_type,
                request.strand,
                internal_limit,
            )

    except Exception as e:
        logger.exception("Pattern search failed")
        return PatmatchSearchResponse(
            success=False,
            error=f"Search failed: {str(e)}",
        )

    # Sort hits by sequence name to group A and B alleles together
    # Sort by base name (without _A/_B suffix) first, then by full name
    def hit_sort_key(hit):
        name = hit[0] or ""  # hit is tuple: (seq_name, start, end, strand, matched_seq)
        # Strip _A or _B suffix for primary sort to group alleles together
        if name.endswith('_A') or name.endswith('_B'):
            base_name = name[:-2]
        elif name.endswith('_a') or name.endswith('_b'):
            base_name = name[:-2]
        else:
            base_name = name
        # Secondary sort by full name puts _A before _B
        return (base_name.upper(), name.upper())

    hits = sorted(hits, key=hit_sort_key)

    # Limit results after sorting
    hits = hits[:request.max_results]

    # Batch load sequences for context (much faster than loading per-hit)
    unique_seq_names = {h[0] for h in hits}
    logger.debug(f"Loading {len(unique_seq_names)} sequences for context")
    sequences_cache = _load_sequences_for_context(
        dataset_config.fasta_file, unique_seq_names
    )

    # Look up feature details (gene name, orf_id) - try both original name and _A allele version
    # Database may only have Feature entries for _A alleles
    lookup_names = set(unique_seq_names)
    # Also try _A version for _B alleles
    for name in unique_seq_names:
        if name.endswith('_B') or name.endswith('_b'):
            lookup_names.add(name[:-2] + '_A')
    feature_details_map = _lookup_feature_details(db, list(lookup_names))

    # Convert to PatmatchHit objects
    patmatch_hits = []
    for seq_name, start, end, strand, matched_seq in hits:
        # Get context from cached sequences
        if seq_name in sequences_cache:
            ctx_before, ctx_after = _get_context_from_sequence(
                sequences_cache[seq_name], start, end
            )
        else:
            ctx_before, ctx_after = "", ""

        # Look up feature details - try _A version for _B alleles since DB has _A entries
        # B alleles may exist in the table but with empty gene_name/orf19_id
        details = feature_details_map.get(seq_name.upper(), {})
        gene_name = details.get("gene_name", "")
        orf_id = details.get("orf19_id", "")

        # Fall back to A allele if B allele has no gene_name or orf19_id
        if (seq_name.endswith('_B') or seq_name.endswith('_b')) and (not gene_name or not orf_id):
            a_version = seq_name[:-2] + '_A'
            a_details = feature_details_map.get(a_version.upper(), {})
            if not gene_name:
                gene_name = a_details.get("gene_name", "")
            if not orf_id:
                orf_id = a_details.get("orf19_id", "")

        # Build description with actual allele name where match was found
        if gene_name:
            description = f"{seq_name}/{gene_name}"
        else:
            description = seq_name

        # Extract chromosome name from sequence name
        chromosome = _extract_chromosome_name(seq_name)

        # Link to the actual allele where match was found
        locus_link = f"/locus/{seq_name}"
        jbrowse_link = None  # Could add JBrowse link based on coordinates

        patmatch_hits.append(PatmatchHit(
            sequence_name=seq_name,
            sequence_description=description,
            match_start=start,
            match_end=end,
            strand="+" if strand == "W" else "-",
            matched_sequence=matched_seq,
            context_before=ctx_before,
            context_after=ctx_after,
            chromosome=chromosome,
            gene_name=gene_name,
            orf_name=seq_name,  # The actual allele where match was found
            orf_id=orf_id,
            locus_link=locus_link,
            jbrowse_link=jbrowse_link,
        ))

    # Build result
    result = PatmatchSearchResult(
        pattern=pattern,
        pattern_type=request.pattern_type.value,
        dataset=dataset_config.display_name,
        strand=request.strand.value,
        total_hits=actual_total_hits,
        hits=patmatch_hits,
        search_params={
            "max_mismatches": request.max_mismatches,
            "max_insertions": request.max_insertions,
            "max_deletions": request.max_deletions,
            "max_results": request.max_results,
        },
        sequences_searched=sequences_searched,
        total_residues_searched=total_residues,
    )

    return PatmatchSearchResponse(
        success=True,
        result=result,
    )


def _map_dataset_to_config_key(dataset_value: str) -> str:
    """
    Map schema dataset enum value to config dataset key.

    Schema uses short names like 'ca22_chromosomes',
    config uses full names like 'genomic_C_albicans_SC5314_A22'.
    """
    # Mapping from schema dataset values to config keys
    mapping = {
        # C. albicans A22
        "ca22_chromosomes": "genomic_C_albicans_SC5314_A22",
        "ca22_orf_genomic": "orf_genomic_C_albicans_SC5314_A22",
        "ca22_orf_coding": "orf_coding_C_albicans_SC5314_A22",
        "ca22_orf_genomic_1kb": "orf_genomic_1000_C_albicans_SC5314_A22",
        "ca22_intergenic": "not_feature_C_albicans_SC5314_A22",
        "ca22_noncoding": "other_features_genomic_C_albicans_SC5314_A22",
        "ca22_orf_protein": "orf_trans_all_C_albicans_SC5314_A22",
        # C. albicans A21
        "ca21_chromosomes": "genomic_C_albicans_SC5314_A21",
        "ca21_orf_genomic": "orf_genomic_C_albicans_SC5314_A21",
        "ca21_orf_coding": "orf_coding_C_albicans_SC5314_A21",
        "ca21_orf_genomic_1kb": "orf_genomic_1000_C_albicans_SC5314_A21",
        "ca21_intergenic": "not_feature_C_albicans_SC5314_A21",
        "ca21_noncoding": "other_features_genomic_C_albicans_SC5314_A21",
        "ca21_orf_protein": "orf_trans_all_C_albicans_SC5314_A21",
        # C. glabrata
        "cg_chromosomes": "genomic_C_glabrata_CBS138_",
        "cg_orf_genomic": "orf_genomic_C_glabrata_CBS138_",
        "cg_orf_coding": "orf_coding_C_glabrata_CBS138_",
        "cg_orf_protein": "orf_trans_all_C_glabrata_CBS138_",
    }

    return mapping.get(dataset_value, dataset_value)


def format_results_tsv(result, include_num_hits: bool = True) -> str:
    """
    Format pattern match results as TSV for download.

    Args:
        result: PatmatchSearchResult object
        include_num_hits: If True, include NumHits column showing hits per sequence

    Output format matches the old PatMatch tool:
    Sequence Name    NumHits    MatchPattern    MatchStartCoord    MatchStopCoord    Strand    LocusInfo
    """
    lines = []

    # Header comments
    lines.append(f"# Pattern Match Results")
    lines.append(f"# Pattern: {result.pattern}")
    lines.append(f"# Type: {result.pattern_type}")
    lines.append(f"# Dataset: {result.dataset}")
    lines.append(f"# Strand: {result.strand}")
    lines.append(f"# Total Hits: {result.total_hits}")
    lines.append(f"# Sequences Searched: {result.sequences_searched}")
    lines.append(f"# Total Residues: {result.total_residues_searched}")
    lines.append("")

    # Count hits per sequence if requested
    if include_num_hits:
        seq_hit_counts = Counter(hit.sequence_name for hit in result.hits)

    # Check if this is a protein search (no strand needed for protein)
    is_protein = result.pattern_type.lower() == "protein"

    # Column headers - includes chromosome, gene name, and ORF ID (orf19.XXXX)
    # Note: ORF Name removed as it's redundant with Sequence Name
    # Note: Strand omitted for protein searches (always single direction)
    if include_num_hits:
        if is_protein:
            lines.append(
                "Sequence Name\tNumHits\tMatchPattern\tMatchStartCoord\tMatchStopCoord\t"
                "Chromosome\tGene Name\tORF ID"
            )
        else:
            lines.append(
                "Sequence Name\tNumHits\tMatchPattern\tMatchStartCoord\tMatchStopCoord\tStrand\t"
                "Chromosome\tGene Name\tORF ID"
            )
    else:
        if is_protein:
            lines.append(
                "Sequence\tDescription\tStart\tEnd\tMatched_Sequence\tContext_Before\tContext_After\t"
                "Chromosome\tGene Name\tORF ID"
            )
        else:
            lines.append(
                "Sequence\tDescription\tStart\tEnd\tStrand\tMatched_Sequence\tContext_Before\tContext_After\t"
                "Chromosome\tGene Name\tORF ID"
            )

    # Sort hits by sequence name to group A and B alleles together
    # Sort by base name (without _A/_B suffix) first, then by full name
    def sort_key(hit):
        name = hit.sequence_name or ""
        # Strip _A or _B suffix for primary sort to group alleles together
        if name.endswith('_A') or name.endswith('_B'):
            base_name = name[:-2]
        elif name.endswith('_a') or name.endswith('_b'):
            base_name = name[:-2]
        else:
            base_name = name
        # Secondary sort by full name puts _A before _B
        return (base_name.upper(), name.upper())

    sorted_hits = sorted(result.hits, key=sort_key)

    # Data rows
    for hit in sorted_hits:
        if include_num_hits:
            num_hits = seq_hit_counts.get(hit.sequence_name, 1)
            if is_protein:
                row = [
                    hit.sequence_description or hit.sequence_name,
                    str(num_hits),
                    hit.matched_sequence,
                    str(hit.match_start),
                    str(hit.match_end),
                    hit.chromosome or "",
                    hit.gene_name or "",
                    hit.orf_id or "",
                ]
            else:
                row = [
                    hit.sequence_description or hit.sequence_name,
                    str(num_hits),
                    hit.matched_sequence,
                    str(hit.match_start),
                    str(hit.match_end),
                    hit.strand,
                    hit.chromosome or "",
                    hit.gene_name or "",
                    hit.orf_id or "",
                ]
        else:
            if is_protein:
                row = [
                    hit.sequence_name,
                    hit.sequence_description or "",
                    str(hit.match_start),
                    str(hit.match_end),
                    hit.matched_sequence,
                    hit.context_before,
                    hit.context_after,
                    hit.chromosome or "",
                    hit.gene_name or "",
                    hit.orf_id or "",
                ]
            else:
                row = [
                    hit.sequence_name,
                    hit.sequence_description or "",
                    str(hit.match_start),
                    str(hit.match_end),
                    hit.strand,
                    hit.matched_sequence,
                    hit.context_before,
                    hit.context_after,
                    hit.chromosome or "",
                    hit.gene_name or "",
                    hit.orf_id or "",
                ]
        lines.append("\t".join(row))

    return "\n".join(lines)
