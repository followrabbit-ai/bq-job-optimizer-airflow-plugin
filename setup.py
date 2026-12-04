from setuptools import setup

setup(
    name="rabbit-bq-optimizer-airflow-plugin",
    version="1.2.0",
    py_modules=["rabbit_bq_optimizer_plugin"],
    package_dir={"": "bq-job-optimizer-airflow"},
    install_requires=[
        "rabbit-bq-job-optimizer>=0.1.19",
    ],
    author="Rabbit Team",
    author_email="success@followrabbit.ai",
    description="Airflow plugin (Airflow 2 and 3) for Rabbit BigQuery Job Optimizer",
    long_description=open("bq-job-optimizer-airflow/README.md").read(),
    long_description_content_type="text/markdown",
    url="https://github.com/followrabbit-ai/bq-job-optimizer-airflow-plugin",
    classifiers=[
        "Framework :: Apache Airflow",
        "Programming Language :: Python :: 3 :: Only",
        "Programming Language :: Python :: 3.9",
        "Programming Language :: Python :: 3.10",
        "Programming Language :: Python :: 3.11",
        "Programming Language :: Python :: 3.12",
        "Programming Language :: Python :: 3.13",
        "License :: OSI Approved :: Apache Software License",
        "Operating System :: OS Independent",
    ],
    python_requires=">=3.9",
    entry_points={
        "airflow.plugins": [
            "rabbit_bq_job_optimizer_plugin = "
            "rabbit_bq_optimizer_plugin:RabbitBQOptimizerPlugin",
        ],
    },
)
