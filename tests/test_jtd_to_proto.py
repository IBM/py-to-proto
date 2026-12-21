"""
Tests for the jtd_to_proto logic
"""

# Third Party
from google.protobuf import any_pb2
from google.protobuf import descriptor as _descriptor
from google.protobuf import descriptor_pb2
from google.protobuf import descriptor_pool as _descriptor_pool
from google.protobuf.descriptor import EnumDescriptor, FieldDescriptor
import pytest

# Local
from py_to_proto.compat import is_field_optional, is_field_repeated
from py_to_proto.descriptor_to_message_class import descriptor_to_message_class
from py_to_proto.json_to_service import json_to_service
from py_to_proto.jtd_to_proto import jtd_to_proto
from py_to_proto.utils import to_upper_camel

## Happy Path ##################################################################


def test_jtd_to_proto_primitives(temp_dpool):
    """Ensure that primitives in JTD can be converted"""
    msg_name = "Foo"
    package = "foo.bar"
    descriptor = jtd_to_proto(
        msg_name,
        package,
        {
            "properties": {
                "foo": {
                    "type": "boolean",
                },
            }
        },
        descriptor_pool=temp_dpool,
        validate_jtd=True,
    )
    # Validate message naming
    assert descriptor.name == msg_name
    assert descriptor.full_name == ".".join([package, msg_name])

    # Validate nested descriptors
    assert not descriptor.nested_types
    assert not descriptor.enum_types
    assert not descriptor.oneofs

    # Validate fields
    fields = dict(descriptor.fields_by_name)
    assert list(fields.keys()) == ["foo"]
    assert fields["foo"].type == fields["foo"].TYPE_BOOL
    assert is_field_optional(fields["foo"])


def test_jtd_to_proto_objects(temp_dpool):
    """Ensure that nested objects can be converted"""
    msg_name = "Foo"
    package = "foo.bar"
    descriptor = jtd_to_proto(
        msg_name,
        package,
        {
            "properties": {
                "buz": {
                    "properties": {
                        "bee": {
                            "type": "boolean",
                        }
                    },
                },
            },
        },
        descriptor_pool=temp_dpool,
        validate_jtd=True,
    )
    # Validate message naming
    assert descriptor.name == msg_name
    assert descriptor.full_name == ".".join([package, msg_name])

    # Validate nested descriptors
    assert len(descriptor.nested_types) == 1
    assert descriptor.nested_types[0].name == "Buz"
    assert descriptor.nested_types[0].full_name == ".".join([package, msg_name, "Buz"])
    assert not descriptor.enum_types
    assert not descriptor.oneofs

    # Validate fields
    fields = dict(descriptor.fields_by_name)
    assert list(fields.keys()) == ["buz"]
    assert fields["buz"].type == fields["buz"].TYPE_MESSAGE
    assert is_field_optional(fields["buz"])


def test_jtd_to_proto_additonal_properties(temp_dpool):
    """Ensure that an object can use 'additionalProperties'"""
    msg_name = "Foo"
    package = "foo.bar"
    descriptor = jtd_to_proto(
        msg_name,
        package,
        {
            "properties": {
                "buz": {
                    "properties": {
                        "blat": {"type": "int8"},
                    },
                    "additionalProperties": True,
                },
            },
        },
        descriptor_pool=temp_dpool,
        validate_jtd=True,
    )
    # Validate message naming
    assert descriptor.name == msg_name
    assert descriptor.full_name == ".".join([package, msg_name])

    # Validate nested descriptors
    nested_types = list(descriptor.nested_types)
    assert len(nested_types) == 1
    assert nested_types[0].name == "Buz"
    assert nested_types[0].full_name == ".".join([package, msg_name, "Buz"])
    nested_fields = dict(nested_types[0].fields_by_name)
    assert set(nested_fields.keys()) == {"blat", "additionalProperties"}
    assert (
        nested_fields["additionalProperties"].type
        == nested_fields["additionalProperties"].TYPE_MESSAGE
    )
    assert (
        nested_fields["additionalProperties"].message_type.full_name
        == "google.protobuf.Struct"
    )
    assert not descriptor.enum_types
    assert not descriptor.oneofs

    # Validate fields
    fields = dict(descriptor.fields_by_name)
    assert list(fields.keys()) == ["buz"]
    assert fields["buz"].type == fields["buz"].TYPE_MESSAGE
    assert is_field_optional(fields["buz"])


def test_jtd_to_proto_timestamp(temp_dpool):
    """Ensure that the timestamp type can be converted"""
    msg_name = "Foo"
    package = "foo.bar"
    descriptor = jtd_to_proto(
        msg_name,
        package,
        {
            "properties": {
                "time": {
                    "type": "timestamp",
                },
            }
        },
        descriptor_pool=temp_dpool,
        validate_jtd=True,
    )
    # Validate message naming
    assert descriptor.name == msg_name
    assert descriptor.full_name == ".".join([package, msg_name])

    # Validate nested descriptors
    assert not descriptor.nested_types
    assert not descriptor.enum_types
    assert not descriptor.oneofs

    # Validate fields
    fields = dict(descriptor.fields_by_name)
    assert list(fields.keys()) == ["time"]
    assert fields["time"].type == fields["time"].TYPE_MESSAGE
    assert fields["time"].message_type.full_name == "google.protobuf.Timestamp"
    assert is_field_optional(fields["time"])


def test_jtd_to_proto_enum(temp_dpool):
    """Ensure that enums can be converted"""
    msg_name = "Foo"
    package = "foo.bar"
    descriptor = jtd_to_proto(
        msg_name,
        package,
        {
            "properties": {
                "bat": {
                    "enum": ["VAMPIRE", "DRACULA"],
                },
            }
        },
        descriptor_pool=temp_dpool,
        validate_jtd=True,
    )
    # Validate message naming
    assert descriptor.name == msg_name
    assert descriptor.full_name == ".".join([package, msg_name])

    # Validate nested descriptors
    assert not descriptor.nested_types
    enum_types = list(descriptor.enum_types)
    assert len(enum_types) == 1
    assert enum_types[0].name == "Bat"
    assert enum_types[0].full_name == ".".join([package, msg_name, "Bat"])
    assert {
        val_name: val.number for val_name, val in enum_types[0].values_by_name.items()
    } == {
        "VAMPIRE": 0,
        "DRACULA": 1,
    }
    assert not descriptor.oneofs

    # Validate fields
    fields = dict(descriptor.fields_by_name)
    assert list(fields.keys()) == ["bat"]
    assert fields["bat"].type == fields["bat"].TYPE_ENUM
    assert is_field_optional(fields["bat"])


def test_jtd_to_proto_arrays_of_primitives(temp_dpool):
    """Ensure that arrays of primitives can be converted"""
    msg_name = "Foo"
    package = "foo.bar"
    descriptor = jtd_to_proto(
        msg_name,
        package,
        {
            "properties": {
                "foo": {
                    "elements": {
                        "type": "boolean",
                    },
                },
            }
        },
        descriptor_pool=temp_dpool,
        validate_jtd=True,
    )
    # Validate message naming
    assert descriptor.name == msg_name
    assert descriptor.full_name == ".".join([package, msg_name])

    # Validate nested descriptors
    assert not descriptor.nested_types
    assert not descriptor.enum_types
    assert not descriptor.oneofs

    # Validate fields
    fields = dict(descriptor.fields_by_name)
    assert list(fields.keys()) == ["foo"]
    assert fields["foo"].type == fields["foo"].TYPE_BOOL
    assert is_field_repeated(fields["foo"])


def test_jtd_to_proto_arrays_of_objects(temp_dpool):
    """Ensure that arrays of objects can be converted"""
    msg_name = "Foo"
    package = "foo.bar"
    descriptor = jtd_to_proto(
        msg_name,
        package,
        {
            "properties": {
                "buz": {
                    "elements": {
                        "properties": {
                            "bee": {
                                "type": "boolean",
                            }
                        },
                    },
                },
            },
        },
        descriptor_pool=temp_dpool,
        validate_jtd=True,
    )
    # Validate message naming
    assert descriptor.name == msg_name
    assert descriptor.full_name == ".".join([package, msg_name])

    # Validate nested descriptors
    nested_types = list(descriptor.nested_types)
    assert len(nested_types) == 1
    assert nested_types[0].name == "Buz"
    assert nested_types[0].full_name == ".".join([package, msg_name, "Buz"])
    assert not descriptor.enum_types
    assert not descriptor.oneofs

    # Validate fields
    fields = dict(descriptor.fields_by_name)
    assert list(fields.keys()) == ["buz"]
    assert fields["buz"].type == fields["buz"].TYPE_MESSAGE
    assert is_field_repeated(fields["buz"])


def test_jtd_to_proto_arrays_of_enums(temp_dpool):
    """Ensure that arrays of enums can be converted"""
    msg_name = "Foo"
    package = "foo.bar"
    descriptor = jtd_to_proto(
        msg_name,
        package,
        {
            "properties": {
                "bat": {
                    "elements": {
                        "enum": ["VAMPIRE", "DRACULA"],
                    },
                },
            }
        },
        descriptor_pool=temp_dpool,
        validate_jtd=True,
    )
    # Validate message naming
    assert descriptor.name == msg_name
    assert descriptor.full_name == ".".join([package, msg_name])

    # Validate nested descriptors
    assert not descriptor.nested_types
    enum_types = list(descriptor.enum_types)
    assert len(enum_types) == 1
    assert enum_types[0].name == "Bat"
    assert enum_types[0].full_name == ".".join([package, msg_name, "Bat"])
    assert {
        val_name: val.number for val_name, val in enum_types[0].values_by_name.items()
    } == {
        "VAMPIRE": 0,
        "DRACULA": 1,
    }
    assert not descriptor.oneofs

    # Validate fields
    fields = dict(descriptor.fields_by_name)
    assert list(fields.keys()) == ["bat"]
    assert fields["bat"].type == fields["bat"].TYPE_ENUM
    assert is_field_repeated(fields["bat"])


def test_jtd_to_proto_maps_to_primitives(temp_dpool):
    """Ensure that maps with primitive values can be converted"""
    msg_name = "Foo"
    package = "foo.bar"
    descriptor = jtd_to_proto(
        msg_name,
        package,
        {
            "properties": {
                "biz": {
                    "values": {
                        "type": "float32",
                    },
                },
            }
        },
        descriptor_pool=temp_dpool,
        validate_jtd=True,
    )
    # Validate message naming
    assert descriptor.name == msg_name
    assert descriptor.full_name == ".".join([package, msg_name])

    # Validate nested descriptors
    assert len(descriptor.nested_types) == 1
    assert descriptor.nested_types[0].name == "BizEntry"
    assert {field.name: field.type for field in descriptor.nested_types[0].fields} == {
        "key": FieldDescriptor.TYPE_STRING,
        "value": FieldDescriptor.TYPE_FLOAT,
    }
    assert not descriptor.enum_types
    assert not descriptor.oneofs

    # Validate fields
    fields = dict(descriptor.fields_by_name)
    assert list(fields.keys()) == ["biz"]
    assert fields["biz"].type == fields["biz"].TYPE_MESSAGE
    assert is_field_repeated(fields["biz"])


@pytest.mark.parametrize(
    "key_type,proto_key_type",
    [
        ("boolean", FieldDescriptor.TYPE_BOOL),
        ("int8", FieldDescriptor.TYPE_INT32),
        ("int16", FieldDescriptor.TYPE_INT32),
        ("int32", FieldDescriptor.TYPE_INT32),
        ("uint32", FieldDescriptor.TYPE_UINT32),
        ("int64", FieldDescriptor.TYPE_INT64),
        ("uint64", FieldDescriptor.TYPE_UINT64),
        ("string", FieldDescriptor.TYPE_STRING),
    ],
)
def test_jtd_to_proto_maps_with_key_type(temp_dpool, key_type, proto_key_type):
    """Ensure that a values schema with a key_type uses that proto type as the
    map key, and that the default remains string
    """
    descriptor = jtd_to_proto(
        "Foo",
        "foo.bar",
        {
            "properties": {
                "biz": {
                    "values": {"type": "float32"},
                    "key_type": key_type,
                },
            }
        },
        descriptor_pool=temp_dpool,
    )
    assert len(descriptor.nested_types) == 1
    assert descriptor.nested_types[0].name == "BizEntry"
    assert {field.name: field.type for field in descriptor.nested_types[0].fields} == {
        "key": proto_key_type,
        "value": FieldDescriptor.TYPE_FLOAT,
    }
    fields = dict(descriptor.fields_by_name)
    assert fields["biz"].type == FieldDescriptor.TYPE_MESSAGE
    assert is_field_repeated(fields["biz"])


def test_jtd_to_proto_map_with_int_keys_round_trips(temp_dpool):
    """Ensure a map keyed by int32 can be built into a message class, set, and
    serialized and parsed back with its integer keys intact
    """
    descriptor = jtd_to_proto(
        "Counts",
        "foo.bar",
        {
            "properties": {
                "counts": {"values": {"type": "string"}, "key_type": "int32"},
            }
        },
        descriptor_pool=temp_dpool,
        validate_jtd=True,
    )
    message_cls = descriptor_to_message_class(descriptor)
    msg = message_cls(counts={1: "one", -7: "neg"})
    parsed = message_cls.FromString(msg.SerializeToString())
    assert dict(parsed.counts) == {1: "one", -7: "neg"}


@pytest.mark.parametrize(
    "key_type", ["float32", "float64", "bytes", "timestamp", "any", "not_a_type"]
)
def test_jtd_to_proto_map_with_bad_key_type(temp_dpool, key_type):
    """Ensure a key_type that is not integral, boolean or string is rejected"""
    with pytest.raises(ValueError):
        jtd_to_proto(
            "Foo",
            "foo.bar",
            {
                "properties": {
                    "biz": {"values": {"type": "int32"}, "key_type": key_type},
                }
            },
            descriptor_pool=temp_dpool,
        )


def test_jtd_to_proto_map_with_non_string_key_type(temp_dpool):
    """Ensure a key_type that is not a type name is rejected"""
    with pytest.raises(ValueError):
        jtd_to_proto(
            "Foo",
            "foo.bar",
            {
                "properties": {
                    "biz": {"values": {"type": "int32"}, "key_type": 5},
                }
            },
            descriptor_pool=temp_dpool,
        )


def test_jtd_to_proto_maps_to_objects(temp_dpool):
    """Ensure that maps with object values can be converted"""
    msg_name = "SomethingElse"
    package = "something.else"
    descriptor = jtd_to_proto(
        msg_name,
        package,
        {
            "properties": {
                "bonk": {
                    "values": {
                        "properties": {
                            "how_hard": {"type": "float32"},
                        },
                    },
                },
            }
        },
        descriptor_pool=temp_dpool,
        validate_jtd=True,
    )
    # Validate message naming
    assert descriptor.name == msg_name
    assert descriptor.full_name == ".".join([package, msg_name])

    # Validate nested descriptors
    assert len(descriptor.nested_types) == 2
    nested_types = {typ.name: typ for typ in descriptor.nested_types}
    assert list(nested_types.keys()) == ["BonkEntry", "BonkValue"]
    assert {field.name: field.type for field in nested_types["BonkEntry"].fields} == {
        "key": FieldDescriptor.TYPE_STRING,
        "value": FieldDescriptor.TYPE_MESSAGE,
    }
    assert {field.name: field.type for field in nested_types["BonkValue"].fields} == {
        "how_hard": FieldDescriptor.TYPE_FLOAT,
    }
    assert not descriptor.enum_types
    assert not descriptor.oneofs

    # Validate fields
    fields = dict(descriptor.fields_by_name)
    assert list(fields.keys()) == ["bonk"]
    assert fields["bonk"].type == fields["bonk"].TYPE_MESSAGE
    assert is_field_repeated(fields["bonk"])


def test_jtd_to_proto_maps_to_enums(temp_dpool):
    """Ensure that maps with enum values can be converted"""
    msg_name = "SomethingElse"
    package = "something.else"
    descriptor = jtd_to_proto(
        msg_name,
        package,
        {
            "properties": {
                "bang": {
                    "values": {
                        "enum": ["BLAM", "KAPOW"],
                    },
                },
            }
        },
        descriptor_pool=temp_dpool,
        validate_jtd=True,
    )
    # Validate message naming
    assert descriptor.name == msg_name
    assert descriptor.full_name == ".".join([package, msg_name])

    # Validate nested descriptors
    assert len(descriptor.nested_types) == 1
    assert descriptor.nested_types[0].name == "BangEntry"
    assert {field.name: field.type for field in descriptor.nested_types[0].fields} == {
        "key": FieldDescriptor.TYPE_STRING,
        "value": FieldDescriptor.TYPE_ENUM,
    }
    assert len(descriptor.enum_types) == 1
    assert descriptor.enum_types[0].name == "BangValue"
    assert {
        val_name: val.number
        for val_name, val in descriptor.enum_types[0].values_by_name.items()
    } == {
        "BLAM": 0,
        "KAPOW": 1,
    }
    assert not descriptor.oneofs

    # Validate fields
    fields = dict(descriptor.fields_by_name)
    assert list(fields.keys()) == ["bang"]
    assert fields["bang"].type == fields["bang"].TYPE_MESSAGE
    assert is_field_repeated(fields["bang"])


def test_jtd_to_proto_oneofs(temp_dpool):
    """Ensure that oneofs can be converted"""
    msg_name = "Foo"
    package = "foo.bar"
    descriptor = jtd_to_proto(
        msg_name,
        package,
        {
            "properties": {
                "bit": {
                    "discriminator": "bitType",
                    "mapping": {
                        "SCREW_DRIVER": {
                            "properties": {
                                "isPhillips": {"type": "boolean"},
                            }
                        },
                        "DRILL": {
                            "properties": {
                                "size": {"type": "float32"},
                            }
                        },
                    },
                },
            }
        },
        descriptor_pool=temp_dpool,
        validate_jtd=True,
    )
    # Validate message naming
    assert descriptor.name == msg_name
    assert descriptor.full_name == ".".join([package, msg_name])

    # Validate nested descriptors
    assert len(descriptor.nested_types) == 2
    nested_types = {typ.name: typ for typ in descriptor.nested_types}
    assert list(nested_types.keys()) == ["SCREWDRIVER", "DRILL"]
    assert not descriptor.enum_types
    assert len(descriptor.oneofs) == 1
    assert descriptor.oneofs[0].name == "bitType"

    # Validate fields
    fields = dict(descriptor.fields_by_name)
    assert list(fields.keys()) == ["screw_driver", "drill"]
    assert fields["screw_driver"].type == fields["screw_driver"].TYPE_MESSAGE
    assert fields["screw_driver"].containing_oneof.name == "bitType"
    assert is_field_optional(fields["screw_driver"])
    assert fields["drill"].type == fields["drill"].TYPE_MESSAGE
    assert fields["screw_driver"].containing_oneof.name == "bitType"
    assert is_field_optional(fields["drill"])


def test_jtd_to_proto_optional_properties(temp_dpool):
    """Ensure that entries in 'optionalProperties' are handled"""
    msg_name = "Foo"
    package = "foo.bar"
    descriptor = jtd_to_proto(
        msg_name,
        package,
        {
            "properties": {
                "foo": {
                    "type": "boolean",
                },
            },
            "optionalProperties": {
                "optionalFoo": {
                    "type": "string",
                },
                "optionalList": {"elements": {"type": "string"}},
            },
        },
        descriptor_pool=temp_dpool,
        validate_jtd=True,
    )
    # Validate message naming
    assert descriptor.name == msg_name
    assert descriptor.full_name == ".".join([package, msg_name])

    # Validate nested descriptors
    assert not descriptor.nested_types
    assert not descriptor.enum_types
    # The optional property will have its field nested inside a `oneof` as well
    # 🌶️🌶️🌶️ Only the `optionalFoo` field gets this special `oneof`.
    # Repeated fields (optionalList) do not get the nested oneof wrapping
    assert len(descriptor.oneofs) == 1
    # The oneof's name has a leading underscore
    assert descriptor.oneofs[0].name == "_optionalFoo"
    assert descriptor.oneofs[0].full_name == ".".join(
        [descriptor.full_name, "_optionalFoo"]
    )
    # This `oneof` is a bit degenerate: it only contains the single field.
    # It's only used to check if the field was supplied or not
    assert len(descriptor.oneofs[0].fields) == 1

    # Validate fields
    fields = dict(descriptor.fields_by_name)
    assert list(fields.keys()) == ["foo", "optionalFoo", "optionalList"]
    assert fields["foo"].type == fields["foo"].TYPE_BOOL
    assert is_field_optional(fields["foo"])
    assert fields["optionalFoo"].type == fields["optionalFoo"].TYPE_STRING
    assert is_field_optional(fields["optionalFoo"])

    # Make sure the optional field has the same field descriptor at the top level of the message and in the oneof
    assert fields["optionalFoo"] is descriptor.oneofs[0].fields[0]


def test_jtd_to_proto_top_level_enum(temp_dpool):
    """Make sure that a top-level enum can be converted"""
    msg_name = "SomeEnum"
    package = "foo.bar"
    descriptor = jtd_to_proto(
        msg_name,
        package,
        {"enum": ["FOO", "BAR"]},
        descriptor_pool=temp_dpool,
        validate_jtd=True,
    )
    assert isinstance(descriptor, EnumDescriptor)
    # Validate message naming
    assert descriptor.name == msg_name
    assert descriptor.full_name == ".".join([package, msg_name])

    # Validate enum values
    assert {
        val_name: val.number for val_name, val in descriptor.values_by_name.items()
    } == {
        "FOO": 0,
        "BAR": 1,
    }


def test_jtd_to_proto_reference_external_descriptor(temp_dpool):
    """Test that values in the JTD schema can be references to other in-memory
    descriptors
    """

    nested_descriptor = jtd_to_proto(
        "Foo",
        "foo.bar",
        {"properties": {"foo": {"type": "string"}}},
        descriptor_pool=temp_dpool,
    )
    wrapper_descriptor = jtd_to_proto(
        "Bar",
        "foo.bar",
        {"properties": {"bar": {"type": nested_descriptor}}},
        descriptor_pool=temp_dpool,
    )
    assert wrapper_descriptor.fields_by_name["bar"].message_type is nested_descriptor


def test_jtd_to_proto_reference_external_enum_descriptor(temp_dpool):
    """Test that values in the JTD schema can be references to other in-memory
    enum descriptors
    """

    enum_descriptor = jtd_to_proto(
        "Foo",
        "foo.bar",
        {"enum": ["FOO", "BAR"]},
        descriptor_pool=temp_dpool,
    )
    wrapper_descriptor = jtd_to_proto(
        "Bar",
        "foo.bar",
        {"properties": {"bar": {"type": enum_descriptor}}},
        descriptor_pool=temp_dpool,
    )
    assert wrapper_descriptor.fields_by_name["bar"].enum_type is enum_descriptor


def test_jtd_to_proto_bytes(temp_dpool):
    """Make sure that fields can have type bytes and that the messages can be
    validated even with bytes which is not in the JTD spec
    """
    bytes_descriptor = jtd_to_proto(
        "HasBytes",
        "foo.bar",
        {"properties": {"foo": {"type": "bytes"}}},
        descriptor_pool=temp_dpool,
        validate_jtd=True,
    )
    bytes_field = bytes_descriptor.fields_by_name["foo"]
    assert bytes_field.type == bytes_field.TYPE_BYTES


def test_jtd_to_proto_any(temp_dpool):
    """Make sure that fields can have type Any and that the messages can be
    validated even with any which is not in the JTD spec
    """
    temp_dpool.AddSerializedFile(any_pb2.DESCRIPTOR.serialized_pb)
    bytes_descriptor = jtd_to_proto(
        "HasAny",
        "foo.bar",
        {"properties": {"foo": {"type": "any"}}},
        validate_jtd=True,
        descriptor_pool=temp_dpool,
    )
    bytes_field = bytes_descriptor.fields_by_name["foo"]
    assert bytes_field.type == bytes_field.TYPE_MESSAGE
    assert bytes_field.message_type.full_name == "google.protobuf.Any"


def test_jtd_to_proto_int64(temp_dpool):
    """Make sure that fields can have type int64 and that the messages can be
    validated.
    """
    int64_descriptor = jtd_to_proto(
        "HasInt64",
        "foo.bar",
        {"properties": {"foo": {"type": "int64"}}},
        descriptor_pool=temp_dpool,
        validate_jtd=True,
    )
    int64_field = int64_descriptor.fields_by_name["foo"]
    assert int64_field.type == int64_field.TYPE_INT64


def test_jtd_to_proto_uint64(temp_dpool):
    """Make sure that fields can have type uint64 and that the messages can be
    validated.
    """
    uint64_descriptor = jtd_to_proto(
        "HasUInt64",
        "foo.bar",
        {"properties": {"foo": {"type": "uint64"}}},
        descriptor_pool=temp_dpool,
        validate_jtd=True,
    )
    uint64_field = uint64_descriptor.fields_by_name["foo"]
    assert uint64_field.type == uint64_field.TYPE_UINT64


def test_jtd_to_proto_default_dpool():
    """This test ensures that without an explicitly passed descriptor pool, the
    default is used. THIS SHOULD BE THE ONLY TEST THAT DOESN'T USE `temp_dpool`!
    """
    jtd_to_proto(
        "Foo",
        "foo.bar",
        {
            "properties": {
                "foo": {
                    "type": "boolean",
                },
            }
        },
    )

    # Tacking on a `jtd_to_service` test here as well so that we don't have
    # two tests each using the default descriptor pool
    json_to_service(
        package="foo.bar",
        name="FooService",
        json_service_def={
            "service": {
                "rpcs": [
                    {
                        "name": "FooPredict",
                        "input_type": "foo.bar.Foo",
                        "output_type": "foo.bar.Foo",
                    }
                ]
            }
        },
    )
    _descriptor_pool.Default().FindMessageTypeByName("foo.bar.Foo")


def test_jtd_to_proto_duplicate_message(temp_dpool):
    """Check that we can register the same message twice"""
    msg_name = "Message"
    package = "package"
    schema = {
        "properties": {
            "fooz": {"properties": {"bar": {"type": "boolean"}}},
        }
    }
    descriptor = jtd_to_proto(
        msg_name,
        package,
        schema,
        descriptor_pool=temp_dpool,
        validate_jtd=True,
    )
    descriptor2 = jtd_to_proto(
        msg_name,
        package,
        schema,
        descriptor_pool=temp_dpool,
        validate_jtd=True,
    )

    assert descriptor is descriptor2


def test_type_names_are_fully_qualified_with_nested_messages(temp_dpool):
    """Make sure that type_names are fully qualified with nested messages."""
    descriptor = jtd_to_proto(
        "First",
        "foo.bar",
        {
            "properties": {
                "second": {
                    "properties": {
                        "third": {"properties": {"fourth": {"type": "string"}}}
                    },
                },
            }
        },
        descriptor_pool=temp_dpool,
    )
    # Copy our descriptor over to a proto & make sure it's type_name look correct
    dproto = descriptor_pb2.DescriptorProto()
    descriptor.CopyToProto(dproto)
    package_mapping = {
        "Second": ".foo.bar.First.Second",
        "Third": ".foo.bar.First.Second.Third",
    }
    # Validate the direct field, i.e., Second, and make sure it has a fully qualified type name
    assert dproto.field[0].type_name == package_mapping["Second"]
    # Validate the nested message, i.e., Third, and make sure it has a fully qualified type name
    assert dproto.nested_type[0].field[0].type_name == package_mapping["Third"]


def test_type_names_are_fully_qualified_with_multiple_packages(temp_dpool):
    """Make sure that type_names are fully qualified with multiple packages."""
    bar_descriptor = jtd_to_proto(
        "Bar",
        "barpackage",
        {"properties": {"mydata": {"type": "string"}}},
        descriptor_pool=temp_dpool,
    )
    foo_descriptor = jtd_to_proto(
        "Foo",
        "foopackage",
        {
            "properties": {
                "external_friend": {"type": bar_descriptor},
            }
        },
        descriptor_pool=temp_dpool,
    )
    foo_dproto = descriptor_pb2.DescriptorProto()
    foo_descriptor.CopyToProto(foo_dproto)
    assert foo_dproto.field[0].type_name == ".barpackage.Bar"


def test_protoc_collision_same_def(temp_dpool):
    """Test that if we do jtd_to_proto -> protoc with the same underlying file name, it is okay."""
    # Happy because the file is named test.jtd_to_proto.outermessage.proto, so we can find it!
    # Note: The file was earlier named outermessage.proto but now we prefix the name with the package name
    protoc_sample = b'\n$test.jtd_to_proto.outermessage.proto\x12\x11test.jtd_to_proto"!\n\x0cOuterMessage\x12\x11\n\tprimitive\x18\x01 \x01(\tb\x06proto3'
    jtd_to_proto(
        name="OuterMessage",
        package="test.jtd_to_proto",
        jtd_def={"properties": {"primitive": {"type": "string"}}},
        validate_jtd=True,
        descriptor_pool=temp_dpool,
    )
    temp_dpool.AddSerializedFile(protoc_sample)


def test_map_to_message_reference(temp_dpool):
    """Test that a map can point to an external message as the value type"""
    msg_one_desc = jtd_to_proto(
        name="Foo",
        package="test.foo.bar",
        jtd_def={"properties": {"foo": {"type": "int32"}}},
        descriptor_pool=temp_dpool,
    )
    map_ref_desc = jtd_to_proto(
        name="Bar",
        package="test.foo.bar",
        jtd_def={"properties": {"bar": {"values": {"type": msg_one_desc}}}},
        descriptor_pool=temp_dpool,
    )
    assert (
        map_ref_desc.fields_by_name["bar"]
        .message_type.fields_by_name["value"]
        .message_type
        is msg_one_desc
    )


def test_map_to_enum_reference(temp_dpool):
    """Test that a map can point to an external enum as the value type"""
    enum_desc = jtd_to_proto(
        name="Foo",
        package="test.foo.bar",
        jtd_def={"enum": ["FOO", "BAR"]},
        descriptor_pool=temp_dpool,
    )
    map_ref_desc = jtd_to_proto(
        name="Bar",
        package="test.foo.bar",
        jtd_def={"properties": {"bar": {"values": {"type": enum_desc}}}},
        descriptor_pool=temp_dpool,
    )
    assert (
        map_ref_desc.fields_by_name["bar"]
        .message_type.fields_by_name["value"]
        .enum_type
        is enum_desc
    )


def test_custom_field_number(temp_dpool):
    """Test that metadata can be used to specify a custom field number"""
    field_number = 42
    descriptor = jtd_to_proto(
        name="CustomFldNum",
        package="foo.bar",
        jtd_def={
            "properties": {
                "foo": {"type": "int32", "metadata": {"field_number": field_number}}
            }
        },
        validate_jtd=True,
        descriptor_pool=temp_dpool,
    )
    assert descriptor.fields_by_name["foo"].number == field_number


def test_custom_field_number_after_sequential_field(temp_dpool):
    """Test that a field without a custom field number does not take a number
    that a later field names in its metadata
    """
    descriptor = jtd_to_proto(
        name="CustomFldNumOrder",
        package="foo.bar",
        jtd_def={
            "properties": {
                "foo": {"type": "string"},
                "bar": {"type": "int32", "metadata": {"field_number": 1}},
            }
        },
        validate_jtd=True,
        descriptor_pool=temp_dpool,
    )
    assert descriptor.fields_by_name["foo"].number == 2
    assert descriptor.fields_by_name["bar"].number == 1


## Error Cases #################################################################


def test_jtd_to_proto_invalid_def():
    """Make sure that the validation catches an invalid JTD definition"""
    with pytest.raises(ValueError):
        jtd_to_proto("Foo", "foo.bar", {"foo": "bar"}, validate_jtd=True)


def test_jtd_to_proto_invalid_top_level():
    """Make sure that an error is raised if the top-level definition is a nested
    field specification
    """
    with pytest.raises(ValueError):
        jtd_to_proto("Foo", "foo.bar", {"type": "boolean"}, validate_jtd=True)


def test_jtd_to_proto_invalid_type_string():
    """Make sure that an error is raised if a type name is given that doesn't
    have a corresponding mapping
    """
    with pytest.raises(ValueError):
        jtd_to_proto(
            "Foo",
            "foo.bar",
            {
                "properties": {
                    "foo": {
                        "type": "widget",
                    },
                },
            },
            validate_jtd=False,
        )


def test_jtd_to_proto_explicit_additional_properties():
    """Make sure that an error is raised if a field is named
    'additionalProperties' and additionalProperties is set to True
    """
    with pytest.raises(ValueError):
        jtd_to_proto(
            "Foo",
            "foo.bar",
            {
                "properties": {
                    "additionalProperties": {
                        "type": "boolean",
                    },
                },
                "additionalProperties": True,
            },
            validate_jtd=False,
        )


def test_jtd_to_proto_duplicate_message_name(temp_dpool):
    """Check that we cannot register a different message with the same name"""
    msg_name = "Foo"
    package = "foo.bar"
    jtd_to_proto(
        msg_name,
        package,
        {
            "properties": {
                "foo": {
                    "type": "boolean",
                },
            }
        },
        descriptor_pool=temp_dpool,
        validate_jtd=True,
    )
    with pytest.raises(TypeError):
        jtd_to_proto(
            msg_name,
            package,
            {
                "properties": {
                    "bar": {
                        "type": "int32",
                    },
                }
            },
            descriptor_pool=temp_dpool,
            validate_jtd=True,
        )


def test_jtd_to_proto_duplicate_enum_name(temp_dpool):
    """Check that we cannot register a different message with the same name with wrong enum vals"""
    msg_name = "Foo"
    package = "foo.bar"
    # The respective values we are going to register
    first_enum_values = ["Hello", "World"]
    second_enum_values = ["Hi", "Planet"]
    jtd_to_proto(
        msg_name,
        package,
        {"enum": first_enum_values},
        descriptor_pool=temp_dpool,
        validate_jtd=True,
    )
    with pytest.raises(TypeError):
        jtd_to_proto(
            msg_name,
            package,
            {"enum": second_enum_values},
            descriptor_pool=temp_dpool,
            validate_jtd=True,
        )


def test_jtd_to_proto_duplicate_enum_name_different_length(temp_dpool):
    """Check that we cannot register a different message with the same name & different enum len"""
    msg_name = "Foo"
    package = "foo.bar"
    # The respective values we are going to register
    first_enum_values = ["Hello", "World"]
    second_enum_values = ["Hello", "World", "And an extra value that we don't expect!"]
    jtd_to_proto(
        msg_name,
        package,
        {"enum": first_enum_values},
        descriptor_pool=temp_dpool,
        validate_jtd=True,
    )
    with pytest.raises(TypeError):
        jtd_to_proto(
            msg_name,
            package,
            {"enum": second_enum_values},
            descriptor_pool=temp_dpool,
            validate_jtd=True,
        )


def test_jtd_to_proto_duplicate_nested_enums(temp_dpool):
    """Check that we cannot register a different message of the same name with sad nested enums"""
    msg_name = "Foo"
    package = "foo.bar"
    # Conflicting values for a nested enum in a message that otherwise aligns
    first_schema = {
        "properties": {
            "baz": {
                "enum": ["Hello", "World"],
            },
        },
    }
    second_schema = {
        "properties": {
            "baz": {
                "enum": ["Hello", "World", "And an extra value that we don't expect!"],
            },
        },
    }
    jtd_to_proto(
        msg_name,
        package,
        first_schema,
        descriptor_pool=temp_dpool,
        validate_jtd=True,
    )
    with pytest.raises(TypeError):
        jtd_to_proto(
            msg_name,
            package,
            second_schema,
            descriptor_pool=temp_dpool,
            validate_jtd=True,
        )


def test_jtd_to_proto_sad_labels(temp_dpool):
    """Check that we cannot register a different message with field properties, e.g., label."""
    msg_name = "Foo"
    package = "foo.bar"
    jtd_to_proto(
        msg_name,
        package,
        {"properties": {"foo": {"type": "int32"}}},
        descriptor_pool=temp_dpool,
        validate_jtd=True,
    )
    with pytest.raises(TypeError):
        jtd_to_proto(
            msg_name,
            package,
            {"properties": {"foo": {"type": "string"}}},
            descriptor_pool=temp_dpool,
            validate_jtd=True,
        )


def test_jtd_to_proto_misaligned_keys(temp_dpool):
    """Check that we cannot register a different message with missing enums, properties."""
    msg_name = "Foo"
    package = "foo.bar"
    jtd_to_proto(
        msg_name,
        package,
        {"enum": ["Hello", "World"]},
        descriptor_pool=temp_dpool,
        validate_jtd=True,
    )
    with pytest.raises(TypeError):
        jtd_to_proto(
            msg_name,
            package,
            {"properties": {"foo": {"type": "string"}}},
            descriptor_pool=temp_dpool,
            validate_jtd=True,
        )


def test_nested_registration_conflict(temp_dpool):
    """Check that we cannot register a different message with a nested change."""
    msg_name = "Foo"
    package = "foo.bar"
    jtd_to_proto(
        msg_name,
        package,
        {
            "properties": {
                "foo": {"properties": {"bar": {"type": "boolean"}}},
            }
        },
        descriptor_pool=temp_dpool,
        validate_jtd=True,
    )
    with pytest.raises(TypeError):
        jtd_to_proto(
            msg_name,
            package,
            {
                "properties": {
                    "foo": {"properties": {"a_sad_nest": {"type": "int32"}}},
                }
            },
            descriptor_pool=temp_dpool,
            validate_jtd=True,
        )


def test_protoc_collision_different_file_names_with_import_compiled_first(temp_dpool):
    """Test that we get a TypeError if we add a protoc compiled object -> do a sad JTD to proto."""
    # This is what happens when you end up importing something compiled by recent
    # versions of protoc; this was generated via protoc version 3.21.12.
    protoc_sample = b'\n\x10sadmessage.proto\x12\x11test.jtd_to_proto"!\n\x0cOuterMessage\x12\x11\n\tprimitive\x18\x01 \x01(\tb\x06proto3'
    temp_dpool.AddSerializedFile(protoc_sample)

    # NOTE - Since the name of the message (OuterMessage) does not match the proto file name
    # we compiled (sadmessage.proto), our direct validation is skipped, because we use that
    # to look up the FileDescriptor. Since we can't find the FileDescriptor, we (currently)
    # can't validate the message types it contains.
    with pytest.raises(TypeError):
        jtd_to_proto(
            name="OuterMessage",
            package="test.jtd_to_proto",
            jtd_def={"properties": {"primitive": {"type": "string"}}},
            validate_jtd=True,
            descriptor_pool=temp_dpool,
        )


def test_protoc_collision_different_file_names_with_import_compiled_last(temp_dpool):
    """Test that we get a TypeError if we do JTD to proto -> add a protoc compiled object."""
    jtd_to_proto(
        name="OuterMessage",
        package="test.jtd_to_proto",
        jtd_def={"properties": {"primitive": {"type": "string"}}},
        validate_jtd=True,
        descriptor_pool=temp_dpool,
    )

    # This is what happens when you end up importing something compiled by recent
    # versions of protoc; this was generated via protoc version 3.21.12.
    protoc_sample = b'\n\x10sadmessage.proto\x12\x11test.jtd_to_proto"!\n\x0cOuterMessage\x12\x11\n\tprimitive\x18\x01 \x01(\tb\x06proto3'
    # Descriptor pool does not like this because it is a different file descriptor and the def
    # of Message type OuterMessage changed; TypeError with duplicate symbols.
    # NOTE - yes, this is a test for the descriptor pool API, but the reason is we test the
    # opposite operation order above, and these error types should be consistent to make them
    # easier for people to understand & handle.
    with pytest.raises(TypeError):
        temp_dpool.AddSerializedFile(protoc_sample)


def test_protoc_collision_different_def_jtd_to_proto_first(temp_dpool):
    """Test that we get a TypeError if we JTD to proto -> import serialized def that conflicts."""
    jtd_to_proto(
        name="OuterMessage",
        package="test.jtd_to_proto",
        jtd_def={"properties": {"foobar": {"type": "int32"}}},
        validate_jtd=True,
        descriptor_pool=temp_dpool,
    )
    # NOTE: This is essentially testing the behavior of protobufs descriptor pool when you have a
    # conflict, but we do this explicitly here since we have a similar test for jtd to proto last;
    # the behavior of these things should be the same, otherwise we may have different behavior
    # based on import order.
    #
    # This is what happens when you end up importing something compiled by recent
    # versions of protoc; this was generated via protoc version 3.21.12.
    protoc_sample = b'\n\x12outermessage.proto\x12\x11test.jtd_to_proto"!\n\x0cOuterMessage\x12\x11\n\tprimitive\x18\x01 \x01(\tb\x06proto3'
    with pytest.raises(TypeError):
        temp_dpool.AddSerializedFile(protoc_sample)


def test_protoc_collision_different_def_jtd_to_proto_last(temp_dpool):
    """Test that we get a TypeError if we import serialized def -> JTD to proto that conflicts."""
    # This is what happens when you end up importing something compiled by recent
    # versions of protoc; this was generated via protoc version 3.21.12.
    protoc_sample = b'\n\x12outermessage.proto\x12\x11test.jtd_to_proto"!\n\x0cOuterMessage\x12\x11\n\tprimitive\x18\x01 \x01(\tb\x06proto3'
    temp_dpool.AddSerializedFile(protoc_sample)
    # Now that it's in our descriptor pool, we are sad in future JTD to proto calls!
    with pytest.raises(TypeError):
        jtd_to_proto(
            name="OuterMessage",
            package="test.jtd_to_proto",
            jtd_def={"properties": {"foobar": {"type": "int32"}}},
            validate_jtd=True,
            descriptor_pool=temp_dpool,
        )


def test_custom_type_mapping_without_string(temp_dpool):
    """Test that an appropriate error is raised when a custom type mapping is
    used that doesn't include "string" but a map is requested with implicit
    string keys
    """
    with pytest.raises(ValueError):
        jtd_to_proto(
            name="NoMapsForYou",
            package="test.foo.bar",
            jtd_def={"properties": {"foo": {"values": {"type": "int32"}}}},
            type_mapping={"int32": _descriptor.FieldDescriptor.TYPE_INT32},
            descriptor_pool=temp_dpool,
        )


def test_bad_custom_type_mapping(temp_dpool):
    """Test that values in a custom type mapping must be int or descriptors"""
    with pytest.raises(ValueError):
        jtd_to_proto(
            name="NoMapsForYou",
            package="test.foo.bar",
            jtd_def={"properties": {"foo": {"type": "int32"}}},
            type_mapping={"int32": "not a type value"},
            descriptor_pool=temp_dpool,
        )


def test_call_with_bad_dict():
    """Make sure that calling with a bad dict that doesn't fall into any of the
    schema checks raises an error
    """
    with pytest.raises(ValueError):
        jtd_to_proto(
            name="Foo",
            package="test.foo.bar",
            jtd_def={"not": "valid"},
        )


## Details #####################################################################


def test_to_upper_camel_empty():
    """Make sure to_upper_camel is safe with an empty string"""
    assert to_upper_camel("") == ""
