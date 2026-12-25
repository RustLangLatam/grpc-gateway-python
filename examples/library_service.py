"""In-memory library used by the examples and the tests (needs ``examples/gen`` on ``sys.path``)."""

from __future__ import annotations

import asyncio

import grpc
from example.v1 import library_pb2 as pb
from example.v1 import library_pb2_grpc as pb_grpc
from google.protobuf import any_pb2, empty_pb2
from google.rpc import error_details_pb2, status_pb2


def _not_found(name: str) -> status_pb2.Status:
    detail = any_pb2.Any()
    detail.Pack(error_details_pb2.ErrorInfo(reason="BOOK_NOT_FOUND", domain="library.example", metadata={"name": name}))
    return status_pb2.Status(
        code=grpc.StatusCode.NOT_FOUND.value[0], message=f"book {name} not found", details=[detail]
    )


async def _abort(context: grpc.aio.ServicerContext, status: status_pb2.Status) -> None:
    await context.abort(
        grpc.StatusCode.NOT_FOUND,
        status.message,
        trailing_metadata=(("grpc-status-details-bin", status.SerializeToString()),),
    )


class LibraryService(pb_grpc.LibraryServiceServicer):
    def __init__(self) -> None:
        self.books: dict[str, pb.Book] = {}
        self._put(
            pb.Book(
                name="shelves/1/books/1",
                title="Dune",
                author="Frank Herbert",
                page_count=412,
                genre=pb.FICTION,
                tags=["classic"],
            )
        )
        self._put(
            pb.Book(name="shelves/1/books/2", title="Cosmos", author="Carl Sagan", page_count=396, genre=pb.SCIENCE)
        )
        self.cancelled = asyncio.Event()

    def _put(self, book: pb.Book) -> None:
        self.books[book.name] = book

    async def _find(self, name: str, context) -> pb.Book:
        book = self.books.get(name)
        if book is None:
            await _abort(context, _not_found(name))
        return book

    async def GetBook(self, request, context):
        await context.send_initial_metadata((("x-served-by", "library"),))
        context.set_trailing_metadata((("x-trailer-info", "done"),))
        return await self._find(request.name, context)

    async def GetBookTitle(self, request, context):
        return await self._find(request.name, context)

    async def CreateBook(self, request, context):
        if not request.book.title:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "title is required")
        book = pb.Book()
        book.CopyFrom(request.book)
        book.name = f"{request.parent}/books/{len(self.books) + 1}"
        self._put(book)
        await context.send_initial_metadata((("x-http-code", "201"),))
        return book

    async def UpdateBook(self, request, context):
        existing = await self._find(request.book.name, context)
        updated = pb.Book()
        updated.CopyFrom(existing)
        if request.HasField("update_mask"):
            request.update_mask.MergeMessage(request.book, updated, replace_repeated_field=True)
        else:
            updated.MergeFrom(request.book)
        self._put(updated)
        return updated

    async def DeleteBook(self, request, context):
        await self._find(request.name, context)
        del self.books[request.name]
        return empty_pb2.Empty()

    async def ArchiveBook(self, request, context):
        book = pb.Book()
        book.CopyFrom(await self._find(request.name, context))
        book.tags.append("archived")
        return book

    def _select(self, request) -> list[pb.Book]:
        books = sorted(self.books.values(), key=lambda b: b.name)
        if request.parent and request.parent != "shelves/broken":
            books = [b for b in books if b.name.startswith(request.parent + "/")]
        if request.genres:
            books = [b for b in books if b.genre in request.genres]
        return books[: request.page_size] if request.page_size > 0 else books

    async def ListBooks(self, request, context):
        return pb.ListBooksResponse(books=self._select(request))

    async def StreamBooks(self, request, context):
        for book in self._select(request):
            yield book
        if request.parent == "shelves/broken":
            await context.abort(grpc.StatusCode.DATA_LOSS, "shelf collapsed")

    async def UploadBooks(self, request_iterator, context):
        count = 0
        async for _ in request_iterator:
            count += 1
        return pb.UploadBooksResponse(count=count)

    async def Chat(self, request_iterator, context):
        async for message in request_iterator:
            yield pb.ChatMessage(text=message.text.upper())

    async def Download(self, request, context):
        from google.api import httpbody_pb2

        for chunk in (f"file {request.path}", "second chunk"):
            yield httpbody_pb2.HttpBody(content_type="text/plain", data=chunk.encode())

    async def Echo(self, request, context):
        incoming: dict[str, list[str]] = {}
        for key, value in context.invocation_metadata():
            if not key.endswith("-bin"):
                incoming.setdefault(key, []).append(value)
        request.metadata.update({k: ",".join(v) for k, v in incoming.items()})
        return request

    async def Unannotated(self, request, context):
        return request

    async def Hold(self, request, context):
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self.cancelled.set()
            raise


async def serve(port: int = 9090) -> grpc.aio.Server:
    server = grpc.aio.server()
    pb_grpc.add_LibraryServiceServicer_to_server(LibraryService(), server)
    server.add_insecure_port(f"127.0.0.1:{port}")
    await server.start()
    return server
