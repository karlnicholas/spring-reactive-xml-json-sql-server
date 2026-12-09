package com.example.spring_reactive_xml_json_sql_server;

import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CoderResult;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicReference;

import io.r2dbc.spi.R2dbcException;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Reactive REST endpoints for SQL Server {@code XML} and native SQL Server 2025 {@code JSON}
 * columns on {@code dbo.documents}.
 */
@RestController
@RequestMapping("/documents")
public class DocumentController {

	private static final int TITLE_MAX_LENGTH = 200;

	private final DocumentRepository repository;

	public DocumentController(DocumentRepository repository) {
		this.repository = repository;
	}

	@GetMapping
	public Flux<DocumentSummary> list() {
		return repository.findAll();
	}

	@PostMapping
	public Mono<ResponseEntity<DocumentRecord>> create(@RequestBody DocumentCreateRequest request) {
		String title = requiredTitle(request);
		return repository.insert(title, request.xmlPayload(), request.jsonPayload())
			.onErrorMap(DocumentController::isDatabaseError, DocumentController::badPayload)
			.map(saved -> ResponseEntity.created(URI.create("/documents/" + saved.id())).body(saved));
	}

	@GetMapping("/{id}")
	public Mono<DocumentRecord> get(@PathVariable int id) {
		return repository.findById(id).switchIfEmpty(notFound(id));
	}

	/**
	 * Streams the {@code XML} column straight from SQL Server over HTTP chunked transfer.
	 */
	@GetMapping(value = "/{id}/xml", produces = MediaType.APPLICATION_XML_VALUE)
	public Flux<DataBuffer> streamXml(@PathVariable int id) {
		return repository.streamXml(id)
			.switchIfEmpty(Flux.error(new ResponseStatusException(
				HttpStatus.NOT_FOUND, "no XML payload for document " + id)))
			.map(DocumentController::encodeUtf8);
	}

	/**
	 * Streams an incoming {@code application/xml} HTTP request body directly into SQL Server
	 * as a streaming {@code Clob} bound with {@code MssqlType.XML}.
	 */
	@PutMapping(value = "/{id}/xml", consumes = {MediaType.APPLICATION_XML_VALUE, MediaType.TEXT_XML_VALUE})
	public Mono<ResponseEntity<Void>> updateXml(
			@PathVariable int id, @RequestBody Flux<DataBuffer> body) {
		return repository.updateXmlStream(id, decodeUtf8(body))
			.onErrorMap(DocumentController::isDatabaseError, DocumentController::badPayload)
			.flatMap(updated -> updated
				? Mono.just(ResponseEntity.noContent().<Void>build())
				: notFound(id));
	}

	/**
	 * Streams the {@code JSON} column straight from SQL Server over HTTP chunked transfer.
	 */
	@GetMapping(value = "/{id}/json", produces = MediaType.APPLICATION_JSON_VALUE)
	public Flux<DataBuffer> streamJson(@PathVariable int id) {
		return repository.streamJson(id)
			.switchIfEmpty(Flux.error(new ResponseStatusException(
				HttpStatus.NOT_FOUND, "no JSON payload for document " + id)))
			.map(DocumentController::encodeUtf8);
	}

	/**
	 * Streams an incoming {@code application/json} HTTP request body directly into SQL Server
	 * as a streaming {@code Clob} bound with {@code MssqlType.JSON}.
	 */
	@PutMapping(value = "/{id}/json", consumes = MediaType.APPLICATION_JSON_VALUE)
	public Mono<ResponseEntity<Void>> updateJson(
			@PathVariable int id, @RequestBody Flux<DataBuffer> body) {
		return repository.updateJsonStream(id, decodeUtf8(body))
			.onErrorMap(DocumentController::isDatabaseError, DocumentController::badPayload)
			.flatMap(updated -> updated
				? Mono.just(ResponseEntity.noContent().<Void>build())
				: notFound(id));
	}

	@GetMapping("/{id}/xml/info")
	public Mono<XmlInfo> xmlInfo(@PathVariable int id) {
		return repository.queryXmlInfo(id)
			.switchIfEmpty(Mono.error(new ResponseStatusException(
				HttpStatus.NOT_FOUND, "no XML payload for document " + id)));
	}

	@GetMapping("/{id}/json/value")
	public Mono<JsonValueResult> jsonValue(@PathVariable int id, @RequestParam String path) {
		if (path == null || path.isBlank()) {
			return Mono.error(new ResponseStatusException(HttpStatus.BAD_REQUEST, "path is required"));
		}
		return repository.queryJsonValue(id, path)
			.onErrorMap(DocumentController::isDatabaseError, DocumentController::badPayload)
			.switchIfEmpty(Mono.error(new ResponseStatusException(
				HttpStatus.NOT_FOUND, "no JSON payload for document " + id)));
	}

	@DeleteMapping("/{id}")
	public Mono<ResponseEntity<Void>> delete(@PathVariable int id) {
		return repository.deleteById(id).flatMap(deleted -> {
			if (deleted) {
				return Mono.just(ResponseEntity.noContent().build());
			}
			return notFound(id);
		});
	}

	private static String requiredTitle(DocumentCreateRequest request) {
		if (request == null || request.title() == null || request.title().isBlank()) {
			throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "title is required");
		}
		if (request.title().length() > TITLE_MAX_LENGTH) {
			throw new ResponseStatusException(
				HttpStatus.BAD_REQUEST, "title must be at most " + TITLE_MAX_LENGTH + " characters");
		}
		return request.title();
	}

	private static boolean isDatabaseError(Throwable error) {
		return error instanceof DataAccessException || error instanceof R2dbcException;
	}

	private static ResponseStatusException badPayload(Throwable ex) {
		Throwable root = ex.getCause() instanceof R2dbcException ? ex.getCause() : ex;
		return new ResponseStatusException(HttpStatus.BAD_REQUEST, root.getMessage(), ex);
	}

	private static <T> Mono<T> notFound(int id) {
		return Mono.error(new ResponseStatusException(HttpStatus.NOT_FOUND, "no document " + id));
	}

	private static DataBuffer encodeUtf8(String chunk) {
		return DefaultDataBufferFactory.sharedInstance.wrap(chunk.getBytes(StandardCharsets.UTF_8));
	}

	/**
	 * Decodes a reactive stream of Netty {@link DataBuffer} chunks into UTF-8 strings while
	 * carrying partial multi-byte UTF-8 sequences across chunk boundaries and releasing every
	 * buffer immediately.
	 */
	private static Flux<CharSequence> decodeUtf8(Flux<DataBuffer> buffers) {
		return Flux.defer(() -> {
			CharsetDecoder decoder = StandardCharsets.UTF_8.newDecoder()
				.onMalformedInput(CodingErrorAction.REPORT)
				.onUnmappableCharacter(CodingErrorAction.REPORT);
			AtomicReference<byte[]> pending = new AtomicReference<>(new byte[0]);

			Flux<CharSequence> chunks = buffers.concatMap(buffer -> {
				byte[] chunk;
				try {
					chunk = new byte[buffer.readableByteCount()];
					buffer.read(chunk);
				}
				finally {
					DataBufferUtils.release(buffer);
				}
				if (chunk.length == 0) {
					return Mono.empty();
				}
				byte[] prev = pending.get();
				byte[] combined;
				if (prev.length == 0) {
					combined = chunk;
				}
				else {
					combined = new byte[prev.length + chunk.length];
					System.arraycopy(prev, 0, combined, 0, prev.length);
					System.arraycopy(chunk, 0, combined, prev.length, chunk.length);
				}
				ByteBuffer in = ByteBuffer.wrap(combined);
				String decoded = decodeBuffer(decoder, in, false);
				if (in.hasRemaining()) {
					byte[] tail = new byte[in.remaining()];
					in.get(tail);
					pending.set(tail);
				}
				else {
					pending.set(new byte[0]);
				}
				return decoded.isEmpty() ? Mono.empty() : Mono.just(decoded);
			});

			Mono<CharSequence> trailer = Mono.defer(() -> {
				byte[] tail = pending.getAndSet(new byte[0]);
				ByteBuffer in = ByteBuffer.wrap(tail);
				String decoded = decodeBuffer(decoder, in, true);
				return decoded.isEmpty() ? Mono.empty() : Mono.just(decoded);
			});

			return chunks.concatWith(trailer);
		});
	}

	private static String decodeBuffer(CharsetDecoder decoder, ByteBuffer in, boolean endOfInput) {
		StringBuilder sb = new StringBuilder(Math.max(16, in.remaining()));
		CharBuffer out = CharBuffer.allocate(Math.max(64, in.remaining() + 16));
		while (true) {
			CoderResult result = decoder.decode(in, out, endOfInput);
			out.flip();
			if (out.hasRemaining()) {
				sb.append(out);
			}
			out.clear();
			if (result.isOverflow()) {
				continue;
			}
			if (result.isError()) {
				throw new ResponseStatusException(
					HttpStatus.BAD_REQUEST, "Invalid UTF-8 payload: " + result);
			}
			break;
		}
		if (endOfInput) {
			while (true) {
				CoderResult flush = decoder.flush(out);
				out.flip();
				if (out.hasRemaining()) {
					sb.append(out);
				}
				out.clear();
				if (!flush.isOverflow()) {
					break;
				}
			}
		}
		return sb.toString();
	}

}
