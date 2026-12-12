# Task data and CSV orders

## M1 · Run input and completion

Revision 0013 gives every existing Run the empty object as its immutable input.
An omitted completion output represents a task with no data, including historical
receipts. Inputs and outputs are JSON objects limited to 65,536 bytes and 32
container levels. Identity uses compact UTF-8 JSON with sorted keys, ordered
arrays and finite numbers (Python JSON number spelling). Invalid payloads return
HTTP 422. Reusing a submission key with different input or version returns 409.
Completion compares output content under the existing Attempt ownership protocol.
State, output and receipt become visible at the same commit.

The built-in `data.echo` handler returns its Run input. Existing workflows can
keep using `demo.echo`. Next milestones add direct dependency delivery, result
lookup, the orders DAG and recovery acceptance.
