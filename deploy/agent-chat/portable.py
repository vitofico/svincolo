"""Portable Chat Completions input. Never replay a provider's private state."""
import json
import re


class Invalid(ValueError):
    pass


def require(condition, reason="Invalid agent chat request"):
    if not condition:
        raise Invalid(reason)


def encode(value):
    return json.dumps(value, separators=(",", ":"), allow_nan=False).encode()


def blocks(content, role):
    if content is None:
        return []
    if isinstance(content, str):
        return [{"type": "text", "text": content}] if content.strip() else []
    require(isinstance(content, list))
    out = []
    for item in content:
        kind = item.get("type")
        if kind in ("text", "input_text", "output_text"):
            require(isinstance(item["text"], str))
            out.extend(blocks(item["text"], role))
        elif kind == "image_url" and role == "user":
            url = item["image_url"]["url"]
            # No remote fetch or relay of arbitrary URLs.
            require(re.match(r"^data:image/(jpeg|png|gif|webp);base64,", url), "Use an inline image")
            out.append({"type": "image", "url": url})
        else:
            raise Invalid("Unsupported message content")
    return out


def parse(body):
    require(isinstance(body, dict) and isinstance(body.get("messages"), list))
    require(body.get("n", 1) == 1 and isinstance(body.get("stream", False), bool))
    require(not body.get("response_format") or body["response_format"].get("type") == "text",
            "Use managed Chat for structured output")
    require(not any(body.get(k) for k in ("functions", "function_call", "audio", "stop",
                                          "previous_response_id", "store", "logprobs")),
            "Unsupported agent chat parameter")
    history = []
    pending = set()
    for message in body["messages"]:
        role = message["role"]
        require(role in ("system", "developer", "user", "assistant", "tool"))
        parts = blocks(message.get("content"), role)
        if role == "tool":
            key = message["tool_call_id"]
            require(key in pending, "Unmatched tool result")
            pending.remove(key)
            parts = [{"type": "result", "id": key, "text": "\n".join(p["text"] for p in parts)}]
        else:
            require(not pending, "Missing tool result")
        for call in message.get("tool_calls") or []:
            key, fn = call["id"], call["function"]
            require(role == "assistant" and key not in pending and isinstance(key, str))
            require(re.fullmatch(r"[a-zA-Z0-9_-]{1,128}", key), "Invalid tool call ID")
            args = json.loads(fn.get("arguments") or "{}")
            require(isinstance(args, dict))
            pending.add(key)
            parts.append({"type": "call", "id": key, "name": fn["name"], "args": args})
        if parts:
            history.append((role, parts))
    require(not pending and history, "Incomplete conversation")
    tools = []
    for spec in body.get("tools") or []:
        require(spec["type"] == "function", "Only client-executed functions are supported")
        fn = spec["function"]
        tools.append({"name": fn["name"], "description": fn.get("description") or "",
                      "parameters": fn.get("parameters") or {"type": "object", "properties": {}}})
    choice = body.get("tool_choice") or "auto"
    if isinstance(choice, dict):
        require(choice["type"] == "function")
        require(any(f["name"] == choice["function"]["name"] for f in tools))
    else:
        require(choice in ("auto", "required", "none"))
    if choice == "none":
        tools = []
    require(tools or choice in ("none", "auto"))
    limit = body.get("max_completion_tokens") or body.get("max_tokens") or 8192
    require(type(limit) is int and 0 < limit <= 1000000)
    return history, tools, choice, limit


def messages(model, parsed, parallel):
    history, tools, choice, limit = parsed
    system, turns = [], []
    for role, parts in history:
        if role in ("system", "developer"):
            system.extend(parts)
            continue
        actor = "assistant" if role == "assistant" else "user"
        if not turns or turns[-1]["role"] != actor:
            turns.append({"role": actor, "content": []})
        for item in parts:
            kind = item["type"]
            if kind == "image":
                media, data = item["url"].split(",", 1)
                item = {"type": "image", "source": {"type": "base64", "data": data,
                                                     "media_type": media[5:].split(";")[0]}}
            elif kind == "call":
                item = {"type": "tool_use", "id": item["id"], "name": item["name"], "input": item["args"]}
            elif kind == "result":
                item = {"type": "tool_result", "tool_use_id": item["id"], "content": item["text"]}
            turns[-1]["content"].append(item)
    request = dict(model=model, messages=turns, stream=True, max_tokens=limit)
    if system:
        request["system"] = system
    if tools:
        request["tools"] = [dict(name=t["name"], description=t["description"],
                                 input_schema=t["parameters"]) for t in tools]
        pick = (dict(type="tool", name=choice["function"]["name"]) if isinstance(choice, dict)
                else dict(type="any" if choice == "required" else "auto"))
        if parallel is False:
            pick["disable_parallel_tool_use"] = True
        request["tool_choice"] = pick
    return request


def responses(model, parsed, parallel):
    history, tools, choice, limit = parsed
    inputs = []
    for role, parts in history:
        content = []
        for item in parts:
            kind = item["type"]
            if kind == "text":
                content.append({"type": "output_text" if role == "assistant" else "input_text",
                                "text": item["text"]})
            elif kind == "image":
                content.append({"type": "input_image", "image_url": item["url"]})
            else:
                if content:
                    inputs.append(dict(role=role, content=content))
                    content = []
                if kind == "call":
                    inputs.append(dict(type="function_call", name=item["name"], call_id=item["id"],
                                       arguments=encode(item["args"]).decode()))
                else:
                    inputs.append(dict(type="function_call_output", call_id=item["id"], output=item["text"]))
        if content:
            inputs.append(dict(role=role, content=content))
    request = dict(model=model, input=inputs, stream=True, store=False, max_output_tokens=limit)
    if tools:
        request["tools"] = [dict(type="function", strict=False, **t) for t in tools]
        request["tool_choice"] = (dict(type="function", name=choice["function"]["name"])
                                  if isinstance(choice, dict) else choice)
        if parallel is not None:
            request["parallel_tool_calls"] = parallel
    return request
