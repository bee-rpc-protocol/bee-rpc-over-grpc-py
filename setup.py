from setuptools import setup, find_packages

setup(
    name='bee-rpc',
    version='0.0.10',

    url='https://github.com/bee-rpc-protocol/bee-rpc-over-grpc-py.git',

    py_modules=[
        'bee_rpc'
    ],
    install_requires=[
        'grpcio==1.56.0',
        # No upper limit: this package does not read FieldDescriptor.label, which protobuf
        # 7.x removed. See bee_rpc.utils.is_repeated_message_field.
        # Not lower: in 4.23.3 and 4.24.4, a garbage collection can free the class of a
        # nested message, and ListFields() then crashes the process (a fault of upb).
        'protobuf>=4.25.8',
    ],
    package_dir={"": "src"},
    packages=find_packages(where="src"),
    python_requires=">=3.11",
)
