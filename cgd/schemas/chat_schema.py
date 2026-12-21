from typing import Literal, Optional

from pydantic import BaseModel, Field


class ChatMessage(BaseModel):
    role: Literal["user", "assistant"]
    content: str = Field(..., max_length=4000)


class ChatRequest(BaseModel):
    messages: list[ChatMessage] = Field(..., min_length=1, max_length=20,
                                        description="Conversation so far; the last message is the user's question")


class ToolUse(BaseModel):
    name: str
    arguments: dict = {}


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
    tables: list[GeneTable] = []
    model: str
    cached: bool = False


class ChatStatus(BaseModel):
    enabled: bool
    model: Optional[str] = None
    provider: Optional[str] = None  # host of the model server, e.g. api.groq.com; "local" for this machine
