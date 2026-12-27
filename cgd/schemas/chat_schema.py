from typing import Literal, Optional

from pydantic import BaseModel, Field


class ChatMessage(BaseModel):
    role: Literal["user", "assistant"]
    content: str = Field(..., max_length=4000)
    # An answer's gene list (systematic names of its first table) and its title, sent back by the page so a follow-up
    # ("do any of these genes ...") can be answered for every gene in it
    genes: Optional[list[str]] = Field(None, max_length=1000)
    gene_list: Optional[str] = Field(None, max_length=300)


class ChatRequest(BaseModel):
    messages: list[ChatMessage] = Field(..., min_length=1, max_length=20,
                                        description="Conversation so far; the last message is the user's question")


class ToolUse(BaseModel):
    name: str
    arguments: dict = {}


class Source(BaseModel):
    """A CGD page an answer was looked up from (link None for a search)."""
    label: str
    link: Optional[str] = None


class TableColumn(BaseModel):
    field: str
    header: str


class GeneTable(BaseModel):
    """A gene list from a lookup, shown under the answer (rows hold gene, systematic_name, description, link)."""
    title: str
    organism: Optional[str] = None
    total: int = Field(description="Genes in the list; rows may hold fewer for very long lists")
    columns: list[TableColumn]
    rows: list[dict]
    workbench: Optional[str] = Field(None, description="Gene List Workbench link that opens the list")


class ChatResponse(BaseModel):
    reply: str
    tools_used: list[ToolUse] = []
    sources: list[Source] = []
    tables: list[GeneTable] = []
    model: str
    cached: bool = False


class ChatStatus(BaseModel):
    enabled: bool
    model: Optional[str] = None
    provider: Optional[str] = None  # host of the model server, e.g. api.groq.com; "local" for this machine


class FeedbackMessage(BaseModel):
    role: Literal["user", "assistant"]
    content: str = Field(..., max_length=20000)


class ChatFeedback(BaseModel):
    """A reader's rating of one answer, with the conversation that led to it."""
    rating: Literal["up", "down"]
    comment: Optional[str] = Field(None, max_length=2000)
    messages: list[FeedbackMessage] = Field(..., min_length=2, max_length=21,
                                            description="Conversation up to and including the rated answer")
    model: Optional[str] = Field(None, max_length=200)
    tools_used: list[ToolUse] = Field([], max_length=30)
