# 1. Source metadata configuration

sources = [
    {
        "source_name": "customers",
        "file_format": "csv"
    },
    {
        "source_name": "airports",
        "file_format": "csv"
    },
    {
        "source_name": "flights",
        "file_format": "csv"
    },
    {
        "source_name": "bookings",
        "file_format": "csv"
    }
]

# 2. Pass source metadata to the workflow

dbutils.jobs.taskValues.set(
    key="sources",
    value=sources
)

# 3. Display source metadata

display(sources)