"""Translate native events to Chat Completions without exposing partial tool calls."""
import json
import time
import uuid

from portable import encode

MAX_STREAM = 16 * 1024 * 1024


class Incomplete(Exception):
    pass


def events(reader):
    left = MAX_STREAM
    data = []
    while left > 0:
        line = reader.readline(left + 1)
        if not line:
            break
        left -= len(line)
        line = line.rstrip(b"\r\n")
        if not line and data:
            raw = b"\n".join(data)
            data = []
            if raw == b"[DONE]":
                break
            yield json.loads(raw)
        elif line.startswith(b"data:"):
            data.append(line[5:].lstrip())
    raise Incomplete("No terminal model event")


def token_counts(raw):
    cached = raw.get("cache_read_input_tokens", 0)
    prompt = raw.get("input_tokens", 0) + cached + raw.get("cache_creation_input_tokens", 0)
    output = raw.get("output_tokens", 0)
    return dict(prompt_tokens=prompt, completion_tokens=output, total_tokens=prompt + output,
                prompt_tokens_details=dict(cached_tokens=(raw.get("input_tokens_details") or {})
                                          .get("cached_tokens", cached)))


def complete_calls(calls):
    result = []
    seen = set()
    for c in calls:
        args = c["arguments"]
        if not isinstance(json.loads(args), dict) or not c["id"] or c["id"] in seen or not c["name"]:
            raise Incomplete("Invalid function call")
        seen.add(c["id"])
        result.append(dict(id=c["id"], type="function", function=dict(name=c["name"], arguments=args)))
    return result


class Answer:
    def __init__(self, tier):
        self.base = dict(id="chatcmpl-" + uuid.uuid4().hex, created=int(time.time()), model=tier)
        self.calls = []
        self.reason = None
        self.usage = {}

    def text(self, reader, api):
        if api == "messages":
            yield from self.messages(reader)
        elif api == "responses":
            yield from self.responses(reader)
        else:
            yield from self.raw_chat(reader)
        if not self.reason:
            raise Incomplete("Missing stop reason")
        if self.reason in ("length", "content_filter"):
            self.calls = []
        elif self.calls:
            self.reason = "tool_calls"

    def messages(self, reader):
        tools = {}
        ended = set()
        for event in events(reader):
            kind = event["type"]
            if kind == "message_start":
                self.usage.update(event["message"].get("usage") or {})
            elif kind == "content_block_start":
                block = event["content_block"]
                if block["type"] == "tool_use":
                    tools[event["index"]] = dict(id=block["id"], name=block["name"],
                                                 arguments=[], initial=block.get("input") or {})
                elif block["type"] == "text" and block.get("text"):
                    yield block["text"]
            elif kind == "content_block_delta":
                delta = event["delta"]
                if delta["type"] == "text_delta":
                    yield delta["text"]
                elif delta["type"] == "input_json_delta":
                    tools[event["index"]]["arguments"].append(delta["partial_json"])
            elif kind == "content_block_stop":
                ended.add(event["index"])
            elif kind == "message_delta":
                self.usage.update(event.get("usage") or {})
                stop = event["delta"].get("stop_reason")
                self.reason = {"max_tokens": "length", "model_context_window_exceeded": "length",
                               "refusal": "content_filter", "tool_use": "tool_calls",
                               "end_turn": "stop", "stop_sequence": "stop"}.get(stop)
            elif kind == "message_stop":
                if self.reason == "tool_calls":
                    if not tools or not ended.issuperset(tools):
                        raise Incomplete("Unfinished tool block")
                    for t in tools.values():
                        t["arguments"] = "".join(t["arguments"]) or encode(t["initial"]).decode()
                    self.calls = complete_calls(tools.values())
                self.usage = token_counts(self.usage)
                return
            elif kind == "error":
                raise Incomplete("Model stream failed")

    def responses(self, reader):
        # The completed response carries authoritative, assembled parallel calls.
        emitted = False
        for event in events(reader):
            kind = event["type"]
            if kind in ("response.output_text.delta", "response.refusal.delta"):
                emitted = True
                yield event["delta"]
            elif kind in ("response.completed", "response.incomplete"):
                response = event["response"]
                if kind == "response.incomplete":
                    why = (response.get("incomplete_details") or {}).get("reason")
                    self.reason = "content_filter" if why == "content_filter" else "length"
                else:
                    self.reason = "stop"
                    self.calls = complete_calls(dict(id=item["call_id"], name=item["name"],
                                                     arguments=item["arguments"])
                                                for item in response["output"] if item["type"] == "function_call")
                if not emitted:
                    for item in response.get("output", []):
                        if item["type"] == "message":
                            for block in item["content"]:
                                yield block.get("text") or block.get("refusal", "")
                self.usage = token_counts(response.get("usage") or {})
                return
            elif kind in ("response.failed", "error"):
                raise Incomplete("Model stream failed")

    def raw_chat(self, reader):
        tools = {}
        for event in events(reader):
            if event.get("usage"):
                self.usage = event["usage"]
            for part in event.get("choices", []):
                delta = part.get("delta") or {}
                if delta.get("content"):
                    yield delta["content"]
                for c in delta.get("tool_calls", []):
                    tool = tools.setdefault(c["index"], dict(id="", name="", arguments=[]))
                    tool["id"] += c.get("id") or ""
                    fn = c.get("function") or {}
                    tool["name"] += fn.get("name") or ""
                    tool["arguments"].append(fn.get("arguments") or "")
                if part.get("finish_reason"):
                    self.reason = part["finish_reason"]
                    if self.reason == "tool_calls":
                        for t in tools.values():
                            t["arguments"] = "".join(t["arguments"])
                        self.calls = complete_calls(tools.values())
                    return

    def full(self, reader, api):
        content = "".join(self.text(reader, api))
        message = dict(role="assistant", content=content or None)
        if self.calls:
            message["tool_calls"] = self.calls
        return dict(self.base, object="chat.completion", usage=self.usage,
                    choices=[dict(index=0, message=message, finish_reason=self.reason)])

    def stream(self, reader, api, include_usage):
        def chunk(delta, reason=None):
            value = dict(self.base, object="chat.completion.chunk",
                         choices=[dict(index=0, delta=delta, finish_reason=reason)])
            return b"data: " + encode(value) + b"\n\n"

        yield chunk({"role": "assistant", "content": ""})
        for text in self.text(reader, api):
            yield chunk({"content": text})
        if self.calls:
            yield chunk({"tool_calls": [dict(index=i, **c) for i, c in enumerate(self.calls)]})
        yield chunk({}, self.reason)
        if include_usage:
            yield b"data: " + encode(dict(self.base, object="chat.completion.chunk", choices=[],
                                            usage=self.usage)) + b"\n\n"
        yield b"data: [DONE]\n\n"
