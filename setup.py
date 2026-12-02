#!/usr/bin/env python3
from setuptools import find_packages, setup
import os


def read_file(filename):
    with open(os.path.join(os.path.dirname(__file__), filename)) as file:
        return file.read()


setup(
    name="radarpipeline",
    version="2.3.0",
    license='Apache',
    description=(
        "A python feature generation and visualization package use with "
        "RADAR-base project data."
    ),
    url="https://github.com/RADAR-base/radarpipeline",
    download_url=(
        'https://github.com/RADAR-base/radarpipeline/archive/refs/tags/'
        'v2.1.0.tar.gz'
    ),
    readme="README.md",
    long_description=read_file('README.md'),
    long_description_content_type='text/markdown',
    author="Heet Sankesara, Amos Folarin",
    author_email="heet.sankesara@kcl.ac.uk, amos.folarin@kcl.ac.uk",
    keywords=['mhealth', 'pipeline', 'big-data'],
    packages=find_packages(),
    python_requires=">=3.11",
    install_requires=[
        "pyspark[sql]>=4.0.0,<5",
        # PySpark 4 does not fully support pandas 3 yet (pandas-on-Spark fails
        # to import with it), so stay on pandas 2.x for now.
        "pandas>=2.2.2,<3",
        # recent pyarrow needs NumPy 2 at runtime but does not declare it
        "numpy>=2.0.0",
        "pyarrow>=18.0.0",
        "scipy>=1.13.0",
        "PyYAML>=6.0.1",
        "GitPython>=3.1.41",
        "strictyaml>=1.7.3",
        # PKey.from_path, used to load SFTP keys, was added in paramiko 3.2
        "paramiko>=3.2.0",
        "avro>=1.11.3",
        "requests>=2.31.0",
    ],
    test_suite="tests",
    include_package_data=True,
    classifiers=[
        "Programming Language :: Python :: 3",
        "License :: OSI Approved :: Apache Software License",
        "Intended Audience :: Science/Research",
        'Programming Language :: Python :: 3.11',
        'Programming Language :: Python :: 3.12',
        'Programming Language :: Python :: 3.13',
        'Programming Language :: Python :: 3.14',
    ],
    entry_points={
        "console_scripts": [
            "radarpipeline = bin.cli:main",
        ]
    }
)
