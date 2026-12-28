import secrets
from typing import Optional

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings.

    Required:
      - DATABASE_URL
      - JWT_SECRET_KEY (or auto-generated for development)

    Optional:
      - DB_SCHEMA: used for prefixing table names in raw SQL: "{schema}.{table}"
      - CGD_DATA_DIR: path to CGD data files (homology alignments, trees, etc.)
    """

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str
    db_schema: Optional[str] = None

    # JWT Authentication settings
    jwt_secret_key: str = Field(
        default_factory=lambda: secrets.token_urlsafe(32),
        validation_alias="JWT_SECRET_KEY",
        description="Secret key for JWT signing. MUST be set in production.",
    )
    jwt_access_token_expire_minutes: int = Field(
        default=10080,
        validation_alias="JWT_ACCESS_TOKEN_EXPIRE_MINUTES",
        description="Access token expiration in minutes (default 1 week)",
    )
    jwt_refresh_token_expire_days: int = Field(
        default=7,
        validation_alias="JWT_REFRESH_TOKEN_EXPIRE_DAYS",
        description="Refresh token expiration in days",
    )
    cookie_domain: Optional[str] = Field(
        default=None,
        validation_alias="COOKIE_DOMAIN",
        description="Domain for auth cookies (e.g., '.dev.candidagenome.org' for cross-subdomain)",
    )

    # Path to CGD data files (Dev: /data, Prod: /data/tools)
    cgd_data_dir: str = Field(
        default="/data",
        validation_alias="CGD_DATA_DIR"
    )

    # PathoYeastract regulation JSON for the locus Regulation tab
    # (defaults to <cgd_data_dir>/regulation/pathoyeastract)
    regulation_data_dir: str = Field(
        default="",
        validation_alias="REGULATION_DATA_DIR"
    )

    # Pangenome study files for the pangenome viewer
    # (defaults to <cgd_data_dir>/pangenome; see scripts/pangenome/load_pangenome_study.py)
    pangenome_data_dir: str = Field(
        default="",
        validation_alias="PANGENOME_DATA_DIR"
    )

    # AI-predicted gene annotations for the locus Summary tab
    # (defaults to <cgd_data_dir>/ai_annotations; see scripts/ai_annotations/load_ai_annotations.py)
    ai_annotation_data_dir: str = Field(
        default="",
        validation_alias="AI_ANNOTATION_DATA_DIR"
    )

    # Text-mined gene-paper suggestions for the curation Gene Suggestions page
    # (defaults to <cgd_data_dir>/gene_suggestions; see scripts/reports/gene_fulltext_test.py)
    gene_suggestion_data_dir: str = Field(
        default="",
        validation_alias="GENE_SUGGESTION_DATA_DIR"
    )

    # Back-compat toggle for CGI-style dispatch endpoint
    allow_search_dispatch: bool = True

    # API prefix (kept constant for reverse-proxy routing)
    api_prefix: str = "/api"

    # Elasticsearch configuration
    elasticsearch_url: str = "http://localhost:9200"
    elasticsearch_index: str = "cgd"
    use_elasticsearch: bool = Field(
        default=True,
        validation_alias="USE_ELASTICSEARCH",
        description="Use Elasticsearch for search (falls back to Oracle if ES unavailable)",
    )

    # BLAST configuration
    blast_bin_path: str = Field(
        default="/tools/ncbi/blast/bin/",
        validation_alias="BLAST_BIN"
    )
    # Note: blast_db_path and fasta_dir default to cgd_data_dir subdirectories
    # but can be overridden via BLAST_DB_DIR and FASTA_DIR env vars
    blast_db_path: str = Field(
        default="",
        validation_alias="BLAST_DB_DIR"
    )
    fasta_dir: str = Field(
        default="",
        validation_alias="FASTA_DIR"
    )
    blast_timeout: int = Field(
        default=300,
        description="BLAST search timeout in seconds"
    )
    blast_clade_conf: Optional[str] = Field(
        default=None,
        validation_alias="BLAST_CLADE_CONF",
        description="Path to external blast_clade.conf file"
    )

    # Bowtie configuration (for CRISPR off-target search)
    bowtie_bin_path: str = Field(
        default="/usr/local/bin/",
        validation_alias="BOWTIE_BIN"
    )
    bowtie_index_path: str = Field(
        default="",
        validation_alias="BOWTIE_INDEX_DIR"
    )

    # SGD backend API (used to fetch S. cerevisiae gene neighborhoods for the
    # synteny viewer's external reference row)
    sgd_backend_url: str = Field(
        default="https://backend.yeastgenome.org",
        validation_alias="SGD_BACKEND_URL",
        description="Base URL of the SGD backend REST API",
    )

    # JBrowse configuration
    jbrowse_base_url: str = Field(
        default="/jbrowse2/",
        validation_alias="JBROWSE_BASE_URL"
    )
    jbrowse_flank: int = Field(
        default=1000,
        description="Flanking base pairs for JBrowse coordinates"
    )

    # Chat assistant: any OpenAI-compatible chat completions server with tool calling
    # (Ollama, vLLM, a hosted provider). The assistant is disabled when LLM_BASE_URL is unset.
    llm_base_url: Optional[str] = Field(
        default=None,
        validation_alias="LLM_BASE_URL",
        description="e.g. http://localhost:11434/v1 for Ollama",
    )
    llm_model: str = Field(default="qwen3:14b", validation_alias="LLM_MODEL")
    llm_api_key: Optional[str] = Field(default=None, validation_alias="LLM_API_KEY")
    llm_timeout: int = Field(default=180, validation_alias="LLM_TIMEOUT", description="Seconds per model call")
    chat_requests_per_minute: int = Field(default=6, validation_alias="CHAT_REQUESTS_PER_MINUTE")
    chat_requests_per_day: int = Field(default=100, validation_alias="CHAT_REQUESTS_PER_DAY")
    chat_cache_seconds: int = Field(default=21600, validation_alias="CHAT_CACHE_SECONDS",
                                    description="How long answers to opening questions are reused (0 = off)")
    chat_feedback_path: str = Field(default="logs/chat_feedback.jsonl", validation_alias="CHAT_FEEDBACK_PATH",
                                    description="Thumbs up/down ratings of chat answers, one JSON object per line")
    # Text of the help and information pages, written by the frontend build (scripts/build-help-index.mjs)
    help_index_path: str = Field(
        default="/opt/cgd_frontend/dist/help-index.json",
        validation_alias="HELP_INDEX_PATH",
    )

    @model_validator(mode="after")
    def set_data_dir_defaults(self) -> "Settings":
        """Set blast_db_path, fasta_dir, and bowtie_index_path defaults based on cgd_data_dir."""
        if not self.blast_db_path:
            self.blast_db_path = f"{self.cgd_data_dir}/blast_datasets/"
        if not self.fasta_dir:
            self.fasta_dir = f"{self.cgd_data_dir}/fasta_files/"
        if not self.bowtie_index_path:
            self.bowtie_index_path = f"{self.cgd_data_dir}/HTS/bowtie_indices/"
        return self


settings = Settings()
