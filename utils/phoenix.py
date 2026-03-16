from functools import wraps
from prefect.artifacts import create_table_artifact
from opentelemetry import trace


def llm_observed_task(
    name: str | None = None,
    phoenix_base_url: str = "http://localhost:6006",
):
    tracer = trace.get_tracer(__name__)

    def decorator(fn):
        task_name = name or fn.__name__

        @wraps(fn)
        def wrapper(*args, **kwargs):

            with tracer.start_as_current_span(task_name) as span:
                result = fn(*args, **kwargs)

                trace_id = format(span.get_span_context().trace_id, "032x")
                phoenix_url = f"{phoenix_base_url}/traces/{trace_id}"

                create_table_artifact(
                    key=f"{task_name}-phoenix-trace",
                    table=[
                        {
                            "task": task_name,
                            "trace_id": trace_id,
                            "phoenix_url": phoenix_url,
                        }
                    ],
                )

                return result

        return wrapper

    return decorator