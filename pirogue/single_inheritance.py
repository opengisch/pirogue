import psycopg

from pirogue.exceptions import TableHasNoPrimaryKey
from pirogue.extensions import InheritanceExtension
from pirogue.information_schema import default_value, primary_key, reference_columns
from pirogue.utils import insert_command, select_columns, table_parts, update_command


class SingleInheritance:
    """
    Creates a join view with associated triggers to edit for a single inheritance.
    """

    def __init__(
        self,
        *,
        connection: psycopg.Connection,
        parent_table: str,
        child_table: str,
        view_schema: str = None,
        view_name: str = None,
        pkey_default_value: bool = False,
        inner_defaults: dict | None = None,
        parent_extensions: list[InheritanceExtension] | None = None,
        child_extensions: list[InheritanceExtension] | None = None,
    ):
        """
        Produces the SQL code of the join table and triggers

        Parameters
        ----------
        connection
            a psycopg.Connection instance
        parent_table
            the parent table, can be schema specified
        child_table
            the child table, can be schema specified
        view_schema
            the schema where the view will written to
        view_name
            the name of the created view, defaults to vw_{parent_table}_{join_table}
        pkey_default_value
            expose the parent reference default (and an independent child key default) on the view for QGIS
        inner_defaults
            dictionary of other columns to default to in case the provided value is null or empty
        parent_extensions
            optional list of InheritanceExtension objects extending the parent table
        child_extensions
            optional list of InheritanceExtension objects extending the child table
        """

        self.conn = connection

        self.pkey_default_value = pkey_default_value
        self.inner_defaults = inner_defaults or {}

        (self.parent_schema, self.parent_table) = table_parts(parent_table)
        (self.child_schema, self.child_table) = table_parts(child_table)
        self.parent_extensions = list(parent_extensions or [])
        self.child_extensions = list(child_extensions or [])

        if view_schema is None:
            if self.parent_schema != self.child_schema:
                raise ValueError(
                    "Destination schema cannot be guessed if different on sources tables."
                )
            else:
                self.view_schema = self.parent_schema
        else:
            self.view_schema = view_schema

        self.view_name = view_name or "vw_{pt}_{ct}".format(
            pt=self.parent_table, ct=self.child_table
        )

        (self.ref_parent_key, parent_referenced_key) = reference_columns(
            self.conn,
            self.child_schema,
            self.child_table,
            foreign_table_schema=self.parent_schema,
            foreign_table_name=self.parent_table,
        )
        try:
            self.child_pkey = primary_key(self.conn, self.child_schema, self.child_table)
        except TableHasNoPrimaryKey:
            self.child_pkey = self.ref_parent_key
        self.parent_pkey = primary_key(self.conn, self.parent_schema, self.parent_table)

        assert self.parent_pkey == parent_referenced_key

    def create(self, commit: bool = True) -> bool:
        """
        Creates the merge view on the specified service
        Returns True in case of success

        Parameters
        ----------
        commit : bool
            Whether to commit the transaction after executing the SQL statements.
        """
        success = True
        for sql in [
            self.__view(),
            self.__insert_trigger(),
            self.__update_trigger(),
            self.__delete_trigger(),
            self.__extras(),
        ]:
            try:
                if sql:
                    cursor = self.conn.cursor()
                    cursor.execute(sql)
            except psycopg.Error as e:
                success = False
                print(f"*** Failing:\n{sql}\n***")
                raise e
        if commit:
            self.conn.commit()
        return success

    def __view(self) -> str:
        """
        Create the inheritance view including optional
        parent and child extensions.
        """

        child_cols = select_columns(
            connection=self.conn,
            table_schema=self.child_schema,
            table_name=self.child_table,
            table_alias=self.child_table,
        )

        parent_cols = select_columns(
            connection=self.conn,
            table_schema=self.parent_schema,
            table_name=self.parent_table,
            table_alias=self.parent_table,
            remove_pkey=True,
        )

        columns = [
            child_cols,
            parent_cols,
        ]

        for extension in self.parent_extensions + self.child_extensions:
            columns.append(extension.select_columns())

        select_clause = ",\n    ".join(column for column in columns if column)

        joins = self._extension_sql(
            "joins",
            self.parent_extensions + self.child_extensions,
        )

        return """
CREATE OR REPLACE VIEW {vs}.{vn} AS
SELECT
    {columns}
FROM {cs}.{ct}
LEFT JOIN {ps}.{pt}
    ON {pt}.{prk} = {ct}.{rpk}
{joins};
""".format(
            vs=self.view_schema,
            vn=self.view_name,
            columns=select_clause,
            cs=self.child_schema,
            ct=self.child_table,
            ps=self.parent_schema,
            pt=self.parent_table,
            prk=self.parent_pkey,
            rpk=self.ref_parent_key,
            joins=joins,
        )

    def __insert_trigger(self) -> str:
        """Insert parent, parent extensions, child, then child extensions.

        Explicit identifiers are preserved. NULL identifiers use the default
        of their own underlying table, and RETURNING updates NEW before
        dependent records are inserted.
        """
        parent_default = default_value(
            self.conn, self.parent_schema, self.parent_table, self.parent_pkey
        )
        child_independent = self.child_pkey != self.ref_parent_key
        child_default = (
            default_value(self.conn, self.child_schema, self.child_table, self.child_pkey)
            if child_independent
            else None
        )

        parent_args = dict(
            connection=self.conn,
            table_schema=self.parent_schema,
            table_name=self.parent_table,
            remap_columns={self.parent_pkey: self.ref_parent_key},
            inner_defaults=self.inner_defaults,
            returning=f"{self.parent_pkey} INTO NEW.{self.ref_parent_key}",
        )
        parent_explicit = insert_command(**parent_args, remove_pkey=False)
        if parent_default is not None:
            parent_generated = insert_command(**parent_args, remove_pkey=True)
            insert_parent = (
                f"IF NEW.{self.ref_parent_key} IS NULL THEN\n"
                f"{parent_generated}\nELSE\n{parent_explicit}\nEND IF;"
            )
        else:
            insert_parent = parent_explicit

        child_args = dict(
            connection=self.conn,
            table_schema=self.child_schema,
            table_name=self.child_table,
            pkey=self.child_pkey,
        )
        # A separate child key is independent of the parent reference.
        # For a shared key, the parent RETURNING value must be used as-is.
        if child_independent:
            child_args["returning"] = f"{self.child_pkey} INTO NEW.{self.child_pkey}"
        child_explicit = insert_command(**child_args, remove_pkey=False)
        if child_independent and child_default is not None:
            child_generated = insert_command(**child_args, remove_pkey=True)
            insert_child = (
                f"IF NEW.{self.child_pkey} IS NULL THEN\n"
                f"{child_generated}\nELSE\n{child_explicit}\nEND IF;"
            )
        else:
            insert_child = child_explicit

        statements = [
            insert_parent,
            self._extension_sql("insert", self.parent_extensions),
            insert_child,
            self._extension_sql("insert", self.child_extensions),
        ]
        insert_sql = "\n\n".join(statement for statement in statements if statement)

        return """
-- INSERT TRIGGER
CREATE OR REPLACE FUNCTION {vs}.ft_{vn}_insert()
RETURNS trigger AS
$BODY$
BEGIN
{insert_sql}
RETURN NEW;
END;
$BODY$
LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS tr_{vn}_on_insert ON {vs}.{vn};
CREATE TRIGGER tr_{vn}_on_insert
INSTEAD OF INSERT ON {vs}.{vn}
FOR EACH ROW
EXECUTE FUNCTION {vs}.ft_{vn}_insert();
""".format(
            vs=self.view_schema, vn=self.view_name, insert_sql=insert_sql
        )

    def __update_trigger(self) -> str:
        """
        Generate UPDATE trigger including extensions.
        """

        update_parent = update_command(
            connection=self.conn,
            table_schema=self.parent_schema,
            table_name=self.parent_table,
            remap_columns={self.parent_pkey: self.ref_parent_key},
        )

        update_child = update_command(
            connection=self.conn,
            table_schema=self.child_schema,
            table_name=self.child_table,
            pkey=self.child_pkey,
            remove_pkey=False,
        )

        statements = [
            update_parent,
            self._extension_sql(
                "update",
                self.parent_extensions,
            ),
            update_child,
            self._extension_sql(
                "update",
                self.child_extensions,
            ),
        ]

        update_sql = "\n\n".join(statement for statement in statements if statement)

        return """
-- UPDATE TRIGGER
CREATE OR REPLACE FUNCTION {vs}.ft_{vn}_update()
RETURNS trigger AS
$BODY$
BEGIN
{update_sql}

RETURN NEW;
END;
$BODY$
LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS tr_{vn}_on_update
ON {vs}.{vn};

CREATE TRIGGER tr_{vn}_on_update
INSTEAD OF UPDATE ON {vs}.{vn}
FOR EACH ROW
EXECUTE PROCEDURE {vs}.ft_{vn}_update();
""".format(
            vs=self.view_schema,
            vn=self.view_name,
            update_sql=update_sql,
        )

    def __delete_trigger(self) -> str:
        """Explicitly delete dependents before their referenced records.

        Each configured extension must implement delete() returning SQL
        that deletes its 1:1 row using OLD.<reference column>.
        """
        child_extension_deletes = self._extension_sql("delete", self.child_extensions)
        parent_extension_deletes = self._extension_sql("delete", self.parent_extensions)
        return """
CREATE OR REPLACE FUNCTION {vs}.ft_{vn}_delete() RETURNS trigger AS
$BODY$
BEGIN
{child_extension_deletes}
DELETE FROM {cs}.{ct} WHERE {rpk} = OLD.{rpk};
{parent_extension_deletes}
DELETE FROM {ps}.{pt} WHERE {ppk} = OLD.{rpk};
RETURN OLD;
END;
$BODY$
LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS tr_{vn}_on_delete ON {vs}.{vn};
CREATE TRIGGER tr_{vn}_on_delete
INSTEAD OF DELETE ON {vs}.{vn}
FOR EACH ROW EXECUTE FUNCTION {vs}.ft_{vn}_delete();
""".format(
            vs=self.view_schema,
            vn=self.view_name,
            cs=self.child_schema,
            ct=self.child_table,
            rpk=self.ref_parent_key,
            ppk=self.parent_pkey,
            ps=self.parent_schema,
            pt=self.parent_table,
            child_extension_deletes=child_extension_deletes,
            parent_extension_deletes=parent_extension_deletes,
        )

    def __extras(self) -> str:
        if not self.pkey_default_value:
            return ""
        defaults = [
            (
                self.ref_parent_key,
                default_value(self.conn, self.parent_schema, self.parent_table, self.parent_pkey),
            )
        ]
        if self.child_pkey != self.ref_parent_key:
            defaults.append(
                (
                    self.child_pkey,
                    default_value(self.conn, self.child_schema, self.child_table, self.child_pkey),
                )
            )
        statements = []
        for column, expression in defaults:
            if expression is not None:
                statements.append(
                    f"ALTER VIEW {self.view_schema}.{self.view_name} "
                    f"ALTER COLUMN {column} SET DEFAULT {expression};"
                )
        return "\n".join(statements)

    def _extension_sql(self, method: str, extensions: list) -> str:
        statements = []
        for extension in extensions:
            handler = getattr(extension, method, None)
            if handler is None:
                raise TypeError(
                    f"{type(extension).__name__} must implement {method}() "
                    "to support explicit extension lifecycle handling"
                )
            sql = handler()
            if sql:
                statements.append(sql)
        return "\n".join(statements)
