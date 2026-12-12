"""Store immutable canonical Run input and successful Attempt output."""

import sqlalchemy as sa
from alembic import op

revision = "0013"
down_revision = "0012"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "workflow_runs",
        sa.Column(
            "input_json", sa.Text(), nullable=False, server_default=sa.text("'{}'")
        ),
    )
    op.add_column("attempt_completions", sa.Column("output_json", sa.Text()))
    op.create_check_constraint(
        "input_object",
        "workflow_runs",
        "octet_length(input_json) <= 65536 "
        "AND json_typeof(input_json::json) = 'object'",
    )
    op.create_check_constraint(
        "output_object",
        "attempt_completions",
        "output_json IS NULL OR (outcome = 'SUCCEEDED' "
        "AND octet_length(output_json) <= 65536 "
        "AND json_typeof(output_json::json) = 'object')",
    )
    op.execute("""
        CREATE FUNCTION dwe_guard_run_input() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='run input is immutable';
        END;
        $$""")
    op.execute("""
        CREATE TRIGGER workflow_runs_immutable_input BEFORE UPDATE ON workflow_runs
        FOR EACH ROW WHEN (OLD.input_json IS DISTINCT FROM NEW.input_json)
        EXECUTE FUNCTION dwe_guard_run_input()""")


def downgrade() -> None:
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT FROM workflow_runs WHERE input_json <> '{}')
               OR EXISTS (SELECT FROM attempt_completions WHERE output_json IS NOT NULL)
            THEN RAISE EXCEPTION 'retained task data requires revision 0013';
            END IF;
        END $$""")
    op.execute("DROP TRIGGER workflow_runs_immutable_input ON workflow_runs")
    op.execute("DROP FUNCTION dwe_guard_run_input()")
    op.drop_column("attempt_completions", "output_json")
    op.drop_column("workflow_runs", "input_json")
