"""Protobuf transport shared by the native smoke and soak clients."""
import engine_pb2 as pb


def field(v):
    if v is None:
        return pb.Field(null_value=True)
    if isinstance(v, bool):
        return pb.Field(flag=v)
    if isinstance(v, int):
        return pb.Field(integer=v) if v < 2**63 else pb.Field(unsigned=v)
    if isinstance(v, float):
        return pb.Field(real=v)
    if isinstance(v, str):
        return pb.Field(text=v)
    if isinstance(v, (tuple, list)):
        return pb.Field(items=pb.Items(values=[field(i) for i in v]))
    return pb.Field(record=record(v))


def record(d):
    return pb.Record(fields={k: field(v) for k, v in d.items()})


def value(f):
    kind = f.WhichOneof("value")
    if kind == "items":
        return [value(i) for i in f.items.values]
    if kind == "record":
        return fields(f.record)
    return None if kind in ("null_value", None) else getattr(f, kind)


def fields(r):
    return {k: value(v) for k, v in r.fields.items()}


def decode(data):
    reply = pb.Reply.FromString(data)
    return dict(fields(reply.diagnostics), code=reply.code, msg=reply.message, data=value(reply.data))
