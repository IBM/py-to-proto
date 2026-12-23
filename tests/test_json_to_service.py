"""
Tests for json_to_service functions
"""
# Standard
from concurrent import futures
from contextlib import contextmanager
from typing import Type
import os
import types

# Third Party
from google.protobuf import descriptor_pool as _descriptor_pool
import grpc
import pytest
import tls_test_tools

# Local
from py_to_proto import descriptor_to_message_class
from py_to_proto.json_to_service import GRPCService, _resolve_rpc_type, json_to_service
from py_to_proto.jtd_to_proto import jtd_to_proto

## Helpers #####################################################################


@pytest.fixture
def foo_message(temp_dpool):
    """Message foo fixture"""
    # google.protobuf.message.Message
    return descriptor_to_message_class(
        jtd_to_proto(
            "Foo",
            "foo.bar",
            {
                "properties": {
                    "foo": {"type": "boolean"},
                },
                "optionalProperties": {
                    "bar": {"type": "float32"},
                },
            },
            descriptor_pool=temp_dpool,
        )
    )


@pytest.fixture
def bar_message(temp_dpool):
    """Message bar fixture"""
    # google.protobuf.message.Message
    return descriptor_to_message_class(
        jtd_to_proto(
            "Bar",
            "foo.bar",
            {
                "properties": {
                    "boo": {"type": "int32"},
                    "baz": {"type": "boolean"},
                }
            },
            descriptor_pool=temp_dpool,
        )
    )


@pytest.fixture
def foo_service_json():
    return {
        "service": {
            "rpcs": [
                {
                    "name": "FooPredict",
                    "input_type": "foo.bar.Foo",
                    "output_type": "foo.bar.Bar",
                }
            ]
        }
    }


@pytest.fixture
def foo_service(temp_dpool, foo_message, bar_message, foo_service_json):
    """Service descriptor fixture"""
    return json_to_service(
        package="foo.bar",
        name="FooService",
        json_service_def=foo_service_json,
        descriptor_pool=temp_dpool,
    )


@contextmanager
def _test_server_client(
    grpc_service: GRPCService,
    servicer_impl_class: Type,
):
    # Boot the server
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=50))
    grpc_service.registration_function(servicer_impl_class(), server)
    open_port = tls_test_tools.open_port()
    server.add_insecure_port(f"[::]:{open_port}")
    server.start()

    # Create the client-side connection
    chan = grpc.insecure_channel(f"localhost:{open_port}")
    my_stub = grpc_service.client_stub_class(chan)

    yield my_stub

    server.stop(grace=0)


## Tests #######################################################################


def test_json_to_service_descriptor(temp_dpool, foo_message, bar_message):
    """Ensure that json can be converted to service descriptor"""

    service_json = {
        "service": {
            "rpcs": [
                {
                    "name": "FooTrain",
                    "input_type": "foo.bar.Foo",
                    "output_type": "foo.bar.Bar",
                },
                {
                    "name": "FooPredict",
                    "input_type": "foo.bar.Foo",
                    "output_type": "foo.bar.Foo",
                },
            ]
        }
    }
    # _descriptor.ServiceDescriptor
    service = json_to_service(
        package="foo.bar",
        name="FooService",
        json_service_def=service_json,
        descriptor_pool=temp_dpool,
    )
    # Validate message naming
    assert service.descriptor.name == "FooService"
    assert len(service.descriptor.methods) == 2


def test_duplicate_services_are_okay(temp_dpool, foo_message, bar_message):
    """Ensure that json can be converted to service descriptor multiple times"""

    service_json = {
        "service": {
            "rpcs": [
                {
                    "name": "FooTrain",
                    "input_type": "foo.bar.Foo",
                    "output_type": "foo.bar.Bar",
                },
                {
                    "name": "FooPredict",
                    "input_type": "foo.bar.Foo",
                    "output_type": "foo.bar.Foo",
                },
            ]
        }
    }
    # _descriptor.ServiceDescriptor
    service = json_to_service(
        package="foo.bar",
        name="FooService",
        json_service_def=service_json,
        descriptor_pool=temp_dpool,
    )

    another_service = json_to_service(
        package="foo.bar",
        name="FooService",
        json_service_def=service_json,
        descriptor_pool=temp_dpool,
    )
    assert service.descriptor == another_service.descriptor


ORIGINAL_SERVICE = {
    "service": {
        "rpcs": [
            {
                "name": "FooTrain",
                "input_type": "foo.bar.Foo",
                "output_type": "foo.bar.Bar",
            }
        ]
    }
}
INVALID_DUPLICATE_SERVICES = [
    {
        "service": {
            "rpcs": [
                {
                    "name": "FooPredict",  # Different method name
                    "input_type": "foo.bar.Foo",
                    "output_type": "foo.bar.Foo",
                }
            ]
        }
    },
    {
        "service": {
            "rpcs": [
                {
                    "name": "FooTrain",
                    "input_type": "foo.bar.Bar",  # Different input
                    "output_type": "foo.bar.Bar",
                }
            ]
        }
    },
    {
        "service": {
            "rpcs": [
                {
                    "name": "FooTrain",
                    "input_type": "foo.bar.Foo",
                    "output_type": "foo.bar.Foo",  # Different output
                }
            ]
        }
    },
    {
        "service": {
            "rpcs": [
                {
                    "name": "FooTrain",
                    "input_type": "foo.bar.Foo",
                    "output_type": "foo.bar.Bar",
                    "client_streaming": True,  # Different client streaming
                }
            ]
        }
    },
    {
        "service": {
            "rpcs": [
                {
                    "name": "FooTrain",
                    "input_type": "foo.bar.Foo",
                    "output_type": "foo.bar.Bar",
                    "server_streaming": True,  # Different server streaming
                }
            ]
        }
    },
]


@pytest.mark.parametrize("schema", INVALID_DUPLICATE_SERVICES)
def test_multiple_services_with_the_same_name_are_not_okay(
    schema, temp_dpool, foo_message, bar_message
):
    """Ensure that json can be converted to service descriptor"""

    json_to_service(
        package="foo.bar",
        name="FooService",
        json_service_def=ORIGINAL_SERVICE,
        descriptor_pool=temp_dpool,
    )

    with pytest.raises(TypeError):
        json_to_service(
            package="foo.bar",
            name="FooService",
            json_service_def=schema,
            descriptor_pool=temp_dpool,
        )


def test_json_to_service_input_validation(temp_dpool, foo_message):
    """Make sure that an error is raised if the service definition is invalid"""
    # This def is missing the `input_type` field
    service_json = {
        "service": {
            "rpcs": [
                {
                    "name": "FooPredict",
                    "output_type": "foo.bar.Foo",
                }
            ]
        }
    }
    with pytest.raises(ValueError) as excinfo:
        json_to_service(
            package="foo.bar",
            name="FooService",
            json_service_def=service_json,
            descriptor_pool=temp_dpool,
        )
    assert "Invalid service json" in str(excinfo.value)


def test_service_descriptor_to_service(foo_service):
    """Ensure that service class can be created from service descriptor"""
    ServiceClass = foo_service.service_class

    assert hasattr(ServiceClass, "FooPredict")
    assert ServiceClass.__name__ == foo_service.descriptor.name


def test_services_can_be_written_to_protobuf_files(foo_service, tmp_path):
    """Ensure that service class can be created from service descriptor"""
    ServiceClass = foo_service.service_class

    assert hasattr(ServiceClass, "to_proto_file")
    assert hasattr(ServiceClass, "write_proto_file")

    tempdir = str(tmp_path)
    ServiceClass.write_proto_file(tempdir)
    assert "fooservice.proto" in os.listdir(tempdir)
    with open(os.path.join(tempdir, "fooservice.proto"), "r") as f:
        assert "service FooService {" in f.read()


def test_service_descriptor_to_client_stub(foo_service):
    """Ensure that client stub can be created from service descriptor"""
    stub_class = foo_service.client_stub_class
    assert hasattr(stub_class(grpc.insecure_channel("localhost:9000")), "FooPredict")
    assert stub_class.__name__ == "FooServiceStub"


def test_service_descriptor_to_registration_function(foo_service):
    """Ensure that server registration function can be created from service descriptor"""

    registration_fn = foo_service.registration_function
    assert isinstance(registration_fn, types.FunctionType)

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=50))
    service_class = foo_service.service_class

    registration_fn(service_class(), server)

    # GORP
    assert (
        "/foo.bar.FooService/FooPredict"
        in server._state.generic_handlers[0]._method_handlers
    )


def test_end_to_end_unary_unary_integration(
    foo_message, bar_message, foo_service, temp_dpool
):
    """Test a full grpc service integration"""
    # Define and start a gRPC service
    class Servicer(foo_service.service_class):
        """gRPC Service Impl"""

        def FooPredict(self, request, context):
            # Test that the `optionalProperty` "bar" of the request can be checked for existence
            if request.foo:
                assert request.HasField("bar")
            else:
                assert not request.HasField("bar")
            return bar_message(boo=42, baz=True)

    with _test_server_client(foo_service, Servicer) as client:
        # nb: we'll set "foo" to the existence of "bar" to put asserts in the request handler
        input = foo_message(foo=True, bar=-9000)

        # Make a gRPC call
        response = client.FooPredict(request=input)
        assert isinstance(response, bar_message)
        assert response.boo == 42
        assert response.baz

        # Test that we can not set `bar` and correctly check that it was not set on the server side
        input = foo_message(foo=False)
        response = client.FooPredict(request=input)
        assert isinstance(response, bar_message)


def test_end_to_end_server_streaming_integration(foo_message, bar_message, temp_dpool):
    service_json = {
        "service": {
            "rpcs": [
                {
                    "name": "FooPredict",
                    "input_type": "foo.bar.Foo",
                    "output_type": "foo.bar.Bar",
                    "server_streaming": True,
                }
            ]
        }
    }
    service = json_to_service(
        package="foo.bar",
        name="FooService",
        json_service_def=service_json,
        descriptor_pool=temp_dpool,
    )

    class Servicer(service.service_class):
        """gRPC Service Impl"""

        def FooPredict(self, request, context):
            return iter(map(lambda i: bar_message(boo=i, baz=True), range(100)))

    with _test_server_client(service, Servicer) as client:
        for i, bar in enumerate(client.FooPredict(request=foo_message())):
            assert bar.boo == i
        assert i == 99


def test_end_to_end_client_streaming_integration(foo_message, bar_message, temp_dpool):
    service_json = {
        "service": {
            "rpcs": [
                {
                    "name": "FooPredict",
                    "input_type": "foo.bar.Foo",
                    "client_streaming": True,
                    "output_type": "foo.bar.Bar",
                }
            ]
        }
    }
    service = json_to_service(
        package="foo.bar",
        name="FooService",
        json_service_def=service_json,
        descriptor_pool=temp_dpool,
    )

    class Servicer(service.service_class):
        """gRPC Service Impl"""

        def FooPredict(self, request_stream, context):
            return bar_message(boo=int(sum(i.bar for i in request_stream)), baz=True)

    with _test_server_client(service, Servicer) as client:
        input = iter(map(lambda i: foo_message(foo=True, bar=i), range(100)))

        # Make a gRPC call
        response = client.FooPredict(input)
        assert response.boo == 4950  # sum of range(100)


def test_end_to_end_client_and_server_streaming_integration(
    foo_message, bar_message, temp_dpool
):
    service_json = {
        "service": {
            "rpcs": [
                {
                    "name": "FooPredict",
                    "input_type": "foo.bar.Foo",
                    "client_streaming": True,
                    "output_type": "foo.bar.Bar",
                    "server_streaming": True,
                }
            ]
        }
    }
    service = json_to_service(
        package="foo.bar",
        name="FooService",
        json_service_def=service_json,
        descriptor_pool=temp_dpool,
    )

    class Servicer(service.service_class):
        """gRPC Service Impl"""

        def FooPredict(self, request_stream, context):
            count = sum(i.bar for i in request_stream)
            return iter(
                map(lambda i: bar_message(boo=int(count), baz=True), range(100))
            )

    with _test_server_client(service, Servicer) as client:
        input = iter(map(lambda i: foo_message(foo=True, bar=i), range(100)))

        # Make a gRPC call
        for i, bar in enumerate(client.FooPredict(input)):
            assert bar.boo == 4950  # sum of range(100)
        assert i == 99


def test_multiple_rpcs_with_streaming(foo_message, bar_message, temp_dpool):
    """ensuring that everything works with more than one endpoint"""
    service_json = {
        "service": {
            "rpcs": [
                {
                    "name": "BarPredict",
                    "input_type": "foo.bar.Foo",
                    "client_streaming": True,
                    "output_type": "foo.bar.Bar",
                    "server_streaming": True,
                },
                {
                    "name": "FooPredict",
                    "input_type": "foo.bar.Foo",
                    "client_streaming": True,
                    "output_type": "foo.bar.Foo",
                    "server_streaming": True,
                },
            ]
        }
    }
    service = json_to_service(
        package="foo.bar",
        name="FooService",
        json_service_def=service_json,
        descriptor_pool=temp_dpool,
    )

    class Servicer(service.service_class):
        """gRPC Service Impl"""

        def BarPredict(self, request_stream, context):
            count = sum(i.bar for i in request_stream)
            return iter(
                map(lambda i: bar_message(boo=int(count), baz=True), range(100))
            )

        def FooPredict(self, request_stream, context):
            count = sum(i.bar for i in request_stream)
            return iter(
                map(lambda i: foo_message(foo=True, bar=float(count)), range(10))
            )

    with _test_server_client(service, Servicer) as client:
        request = iter(map(lambda i: foo_message(foo=True, bar=i), range(100)))

        # Make a gRPC call
        for i, bar in enumerate(client.BarPredict(request)):
            assert bar.boo == 4950  # sum of range(100)
        assert i == 99

        request_2 = iter(map(lambda i: foo_message(foo=True, bar=i), range(100)))
        for i, foo in enumerate(client.FooPredict(request_2)):
            assert foo.bar == 4950.0  # sum of range(100)
        assert i == 9


def test_json_to_service_with_descriptors(temp_dpool, foo_message, bar_message):
    """RPC input/output types may be descriptors or message classes (#25)."""
    service_json = {
        "service": {
            "rpcs": [
                {
                    "name": "FooPredict",
                    "input_type": foo_message.DESCRIPTOR,
                    "output_type": bar_message,
                }
            ]
        }
    }
    service = json_to_service(
        package="foo.bar",
        name="FooService",
        json_service_def=service_json,
        descriptor_pool=temp_dpool,
    )
    assert service.descriptor.name == "FooService"
    method = service.descriptor.methods[0]
    assert method.input_type.full_name == "foo.bar.Foo"
    assert method.output_type.full_name == "foo.bar.Bar"


def test_json_to_service_with_descriptor_from_other_pool(temp_dpool):
    """A descriptor whose file is not in the pool is imported (#25)."""
    # Third Party
    from google.protobuf import descriptor_pool as _dp

    other_pool = _dp.DescriptorPool()
    other_foo = jtd_to_proto(
        "OtherFoo",
        "other.pkg",
        {"properties": {"x": {"type": "int32"}}},
        descriptor_pool=other_pool,
    )
    service_json = {
        "service": {
            "rpcs": [
                {
                    "name": "OtherPredict",
                    "input_type": other_foo,
                    "output_type": other_foo,
                }
            ]
        }
    }
    service = json_to_service(
        package="other.pkg",
        name="OtherService",
        json_service_def=service_json,
        descriptor_pool=temp_dpool,
    )
    assert service.descriptor.methods[0].input_type.full_name == "other.pkg.OtherFoo"


def test_json_to_service_with_descriptors_rejects_extra_keys(
    temp_dpool, foo_message, bar_message
):
    """Descriptor types do not bypass validation of the rest of the def."""
    service_json = {
        "service": {
            "bogus": 1,
            "rpcs": [
                {
                    "name": "FooPredict",
                    "input_type": foo_message.DESCRIPTOR,
                    "output_type": bar_message.DESCRIPTOR,
                }
            ],
        }
    }
    with pytest.raises(ValueError, match="Invalid service json"):
        json_to_service(
            package="foo.bar",
            name="FooService",
            json_service_def=service_json,
            descriptor_pool=temp_dpool,
        )


@pytest.mark.parametrize(
    "service_json",
    [
        None,  # Not a dict
        {},  # No "service"
        {"service": {}},  # No "rpcs"
        {"service": None},  # "service" is not a dict
        {"service": {"rpcs": ["FooPredict"]}},  # RPC is not a dict
        {"service": {"rpcs": None}},  # "rpcs" is not a list
        {"service": {"rpcs": 1}},
        {"service": {"rpcs": {}}},
        {"service": {"rpcs": ""}},
        {"service": {"rpcs": ()}},
    ],
)
def test_json_to_service_malformed_def(service_json, temp_dpool):
    """Defs that can't be normalized are still rejected by validation"""
    with pytest.raises(ValueError, match="Invalid service json"):
        json_to_service(
            package="foo.bar",
            name="FooService",
            json_service_def=service_json,
            descriptor_pool=temp_dpool,
        )


def test_json_to_service_with_descriptor_dependencies_from_other_pool(temp_dpool):
    """Dependencies of a descriptor from another pool are imported too (#25)."""
    other_pool = _descriptor_pool.DescriptorPool()
    inner = jtd_to_proto(
        "Inner",
        "other.dep",
        {"properties": {"x": {"type": "int32"}}},
        descriptor_pool=other_pool,
    )
    outer = jtd_to_proto(
        "Outer",
        "other.pkg",
        {"properties": {"inner": {"type": inner}}},
        descriptor_pool=other_pool,
    )
    assert inner.file.name in [dep.name for dep in outer.file.dependencies]

    service = json_to_service(
        package="other.pkg",
        name="OtherService",
        json_service_def={
            "service": {
                "rpcs": [{"name": "Predict", "input_type": outer, "output_type": outer}]
            }
        },
        descriptor_pool=temp_dpool,
    )

    input_type = service.descriptor.methods[0].input_type
    assert input_type.full_name == "other.pkg.Outer"
    assert input_type.fields_by_name["inner"].message_type is (
        temp_dpool.FindMessageTypeByName("other.dep.Inner")
    )


@pytest.mark.parametrize("value", [None, 1, object()])
def test_resolve_rpc_type_rejects_unsupported_values(value, temp_dpool):
    """Anything but a name, descriptor, or message class is rejected. This is
    tested directly since json_to_service validation rejects these values first.
    """
    with pytest.raises(ValueError, match="RPC type must be a name"):
        _resolve_rpc_type(value, temp_dpool)
