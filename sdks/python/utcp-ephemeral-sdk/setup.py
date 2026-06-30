from setuptools import setup, find_packages

setup(
    name="utcp-ephemeral-sdk",
    version="0.1.0",
    author="UTCP Team",
    description="Python SDK for UTCP Ephemeral Gateway",
    long_description="Python SDK for UTCP Ephemeral Gateway.",
    long_description_content_type="text/plain",
    url="https://github.com/diamantisk/utcp_gateway",
    packages=find_packages(),
    classifiers=[
        "Development Status :: 3 - Alpha",
        "Intended Audience :: Developers",
        "License :: OSI Approved :: MIT License",
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.8",
        "Programming Language :: Python :: 3.9",
        "Programming Language :: Python :: 3.10",
        "Programming Language :: Python :: 3.11",
    ],
    python_requires=">=3.8",
    install_requires=[
        "grpcio>=1.60.0",
        "grpcio-tools>=1.60.0",
        "websockets>=12.0",
        "pydantic>=2.0",
        "PyJWT>=2.8.0",
        "asyncio>=3.4.3",
    ],
    extras_require={
        "dev": [
            "pytest>=7.0",
            "pytest-asyncio>=0.21",
            "black>=23.0",
            "mypy>=1.0",
        ],
    },
)
