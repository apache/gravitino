# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

from functools import singledispatchmethod
from typing import Optional, cast, overload

from gravitino.api.audit import Audit
from gravitino.api.rel.column import Column
from gravitino.api.rel.expressions.distributions.distribution import Distribution
from gravitino.api.rel.expressions.distributions.distributions import Distributions
from gravitino.api.rel.expressions.expression import Expression
from gravitino.api.rel.expressions.function_expression import FunctionExpression
from gravitino.api.rel.expressions.literals.literal import Literal
from gravitino.api.rel.expressions.literals.literals import Literals
from gravitino.api.rel.expressions.named_reference import FieldReference, NamedReference
from gravitino.api.rel.expressions.sorts.sort_order import SortOrder
from gravitino.api.rel.expressions.sorts.sort_orders import SortOrders
from gravitino.api.rel.expressions.transforms.transform import (
    SingleFieldTransform,
    Transform,
)
from gravitino.api.rel.expressions.transforms.transforms import Transforms
from gravitino.api.rel.expressions.unparsed_expression import UnparsedExpression
from gravitino.api.rel.indexes.index import Index
from gravitino.api.rel.indexes.indexes import Indexes
from gravitino.api.rel.partitions.identity_partition import IdentityPartition
from gravitino.api.rel.partitions.list_partition import ListPartition
from gravitino.api.rel.partitions.partition import Partition
from gravitino.api.rel.partitions.partitions import Partitions
from gravitino.api.rel.partitions.range_partition import RangePartition
from gravitino.api.rel.representation import Representation
from gravitino.api.rel.sql_representation import SQLRepresentation
from gravitino.api.rel.table import Table
from gravitino.api.rel.table_change import (
    AddColumn,
    DeleteColumn,
    RenameColumn,
    TableChange,
    UpdateColumnAutoIncrement,
    UpdateColumnComment,
    UpdateColumnDefaultValue,
    UpdateColumnNullability,
    UpdateColumnPosition,
    UpdateColumnType,
)
from gravitino.api.rel.types.types import Types
from gravitino.dto.rel.column_dto import ColumnDTO
from gravitino.dto.rel.distribution_dto import DistributionDTO
from gravitino.dto.rel.expressions.field_reference_dto import FieldReferenceDTO
from gravitino.dto.rel.expressions.func_expression_dto import FuncExpressionDTO
from gravitino.dto.rel.expressions.function_arg import FunctionArg
from gravitino.dto.rel.expressions.literal_dto import LiteralDTO
from gravitino.dto.rel.expressions.unparsed_expression_dto import UnparsedExpressionDTO
from gravitino.dto.rel.indexes.index_dto import IndexDTO
from gravitino.dto.rel.partitioning.bucket_partitioning_dto import BucketPartitioningDTO
from gravitino.dto.rel.partitioning.day_partitioning_dto import DayPartitioningDTO
from gravitino.dto.rel.partitioning.function_partitioning_dto import (
    FunctionPartitioningDTO,
)
from gravitino.dto.rel.partitioning.hour_partitioning_dto import HourPartitioningDTO
from gravitino.dto.rel.partitioning.identity_partitioning_dto import (
    IdentityPartitioningDTO,
)
from gravitino.dto.rel.partitioning.list_partitioning_dto import ListPartitioningDTO
from gravitino.dto.rel.partitioning.month_partitioning_dto import MonthPartitioningDTO
from gravitino.dto.rel.partitioning.partitioning import (
    Partitioning,
    SingleFieldPartitioning,
)
from gravitino.dto.rel.partitioning.range_partitioning_dto import RangePartitioningDTO
from gravitino.dto.rel.partitioning.truncate_partitioning_dto import (
    TruncatePartitioningDTO,
)
from gravitino.dto.rel.partitioning.year_partitioning_dto import YearPartitioningDTO
from gravitino.dto.rel.partitions.identity_partition_dto import IdentityPartitionDTO
from gravitino.dto.rel.partitions.list_partition_dto import ListPartitionDTO
from gravitino.dto.rel.partitions.partition_dto import PartitionDTO
from gravitino.dto.rel.partitions.range_partition_dto import RangePartitionDTO
from gravitino.dto.rel.representation_dto import RepresentationDTO
from gravitino.dto.rel.sort_order_dto import SortOrderDTO
from gravitino.dto.rel.sql_representation_dto import SQLRepresentationDTO
from gravitino.dto.rel.table_dto import TableDTO
from gravitino.dto.requests.table_update_request import (
    TableUpdateRequest,
    TableUpdateRequestBase,
)
from gravitino.exceptions.base import IllegalArgumentException


class DTOConverters:
    """Utility class for converting between DTOs and domain objects."""

    _SINGLE_FIELD_TRANSFORM_TYPES = {
        Transforms.NAME_OF_IDENTITY: IdentityPartitioningDTO,
        Transforms.NAME_OF_YEAR: YearPartitioningDTO,
        Transforms.NAME_OF_MONTH: MonthPartitioningDTO,
        Transforms.NAME_OF_DAY: DayPartitioningDTO,
        Transforms.NAME_OF_HOUR: HourPartitioningDTO,
    }

    @staticmethod
    def from_function_arg(arg: FunctionArg) -> Expression:
        """Converts a FunctionArg DTO to an Expression.

        Args:
            arg (FunctionArg): The function argument DTO to be converted.

        Returns:
            Expression: The expression.
        """
        arg_type = arg.arg_type()
        if arg_type is FunctionArg.ArgType.LITERAL:
            dto = cast(LiteralDTO, arg)
            if dto.value() is None or dto.data_type() == Types.NullType.get():
                return Literals.NULL
            data_type = dto.data_type()
            if DTOConverters._is_binary_or_fixed(data_type):
                return Literals.of(
                    DTOConverters._decode_binary_hex(dto.value(), data_type), data_type
                )
            return Literals.of(dto.value(), data_type)
        if arg_type is FunctionArg.ArgType.FIELD:
            dto = cast(FieldReferenceDTO, arg)
            return NamedReference.field(dto.field_name())
        if arg_type is FunctionArg.ArgType.FUNCTION:
            dto = cast(FuncExpressionDTO, arg)
            return FunctionExpression.of(
                dto.function_name(), *DTOConverters.from_function_args(dto.args())
            )
        if arg_type is FunctionArg.ArgType.UNPARSED:
            dto = cast(UnparsedExpressionDTO, arg)
            return UnparsedExpression.of(dto.unparsed_expression())
        raise IllegalArgumentException(f"Unsupported expression type: {arg}")

    @staticmethod
    def from_function_args(args: list[FunctionArg]) -> list[Expression]:
        """Converts a FunctionArg DTO to an Expression.

        Args:
            args (list[FunctionArg]): The function argument DTOs to be converted.

        Returns:
            list[Expression]: The list of expressions.
        """
        if not args:
            return Expression.EMPTY_EXPRESSION
        return [DTOConverters.from_function_arg(arg) for arg in args]

    @singledispatchmethod
    @staticmethod
    def from_dto(dto) -> object:
        raise IllegalArgumentException(f"Unsupported DTO type: {type(dto)}")

    @from_dto.register
    @staticmethod
    def _(dto: DistributionDTO) -> Distribution:
        """Converts a DistributionDTO to a Distribution.

        Args:
            dto (DistributionDTO): The distribution DTO.

        Returns:
            Distribution: The distribution.
        """
        if dto is None or DistributionDTO.NONE.equals(dto):
            return Distributions.NONE

        return Distributions.of(
            dto.strategy(),
            dto.number(),
            *DTOConverters.from_function_args(dto.args()),
        )

    @from_dto.register
    @staticmethod
    def _(dto: IndexDTO) -> Index:
        """Converts an IndexDTO to an Index.

        Args:
            dto (IndexDTO): The Index DTO to be converted.

        Returns:
            Index: The index.
        """
        return Indexes.of(dto.type(), dto.name(), dto.field_names(), dto.properties())

    @from_dto.register
    @staticmethod
    def _(dto: SortOrderDTO) -> SortOrder:
        """Converts a SortOrderDTO to a SortOrder.

        Args:
            dto (SortOrderDTO): The sort order DTO to be converted.

        Returns:
            SortOrder: The sort order.
        """
        return SortOrders.of(
            DTOConverters.from_function_arg(dto.sort_term()),
            dto.direction(),
            dto.null_ordering(),
        )

    @from_dto.register
    @staticmethod
    def _(dto: ColumnDTO) -> Column:
        """Converts a ColumnDTO to a Column.

        Args:
            dto (ColumnDTO): The column DTO to be converted.

        Returns:
            Column: The column.
        """
        if (
            dto.default_value() == Column.DEFAULT_VALUE_NOT_SET
            and dto.initial_default_value() == Column.INITIAL_DEFAULT_VALUE_NOT_SET
        ):
            return dto
        default_value = (
            Column.DEFAULT_VALUE_NOT_SET
            if dto.default_value() == Column.DEFAULT_VALUE_NOT_SET
            else DTOConverters.from_function_arg(dto.default_value())
        )
        initial_default_value = (
            Column.INITIAL_DEFAULT_VALUE_NOT_SET
            if dto.initial_default_value() == Column.INITIAL_DEFAULT_VALUE_NOT_SET
            else DTOConverters.from_function_arg(dto.initial_default_value())
        )
        return Column.of(
            dto.name(),
            dto.data_type(),
            dto.comment(),
            dto.nullable(),
            dto.auto_increment(),
            default_value,
            initial_default_value,
            generated=dto.generated(),
        )

    @from_dto.register
    @staticmethod
    def _(dto: SQLRepresentationDTO) -> SQLRepresentation:
        """Converts a SQLRepresentationDTO to a SQLRepresentation.

        Args:
            dto (SQLRepresentationDTO): The SQLRepresentation DTO to be converted.

        Returns:
            SQLRepresentation: The SQLRepresentation.
        """
        return SQLRepresentation(_dialect=dto.dialect(), _sql=dto.sql())

    @from_dto.register
    @staticmethod
    def _(dto: PartitionDTO) -> Partition:
        """Converts a PartitionDTO to a Partition.

        Args:
            dto (PartitionDTO): The partition DTO to be converted.

        Returns:
            Partition: The partition.
        """
        if isinstance(dto, IdentityPartitionDTO):
            return Partitions.identity(
                dto.name(),
                dto.field_names(),
                [
                    cast(Literal, DTOConverters.from_function_arg(value))
                    for value in dto.values()
                ],
                dto.properties(),
            )
        if isinstance(dto, RangePartitionDTO):
            return Partitions.range(
                dto.name(),
                cast(Literal, DTOConverters.from_function_arg(dto.upper())),
                cast(Literal, DTOConverters.from_function_arg(dto.lower())),
                dto.properties(),
            )
        if isinstance(dto, ListPartitionDTO):
            return Partitions.list(
                dto.name(),
                [
                    [
                        cast(Literal, DTOConverters.from_function_arg(value))
                        for value in values
                    ]
                    for values in dto.lists()
                ],
                dto.properties(),
            )
        raise IllegalArgumentException(f"Unsupported partition type: {dto.type()}")

    @from_dto.register
    @staticmethod
    def _(dto: Partitioning) -> Transform:  # pylint: disable=too-many-return-statements
        """Converts a partitioning DTO to a Transform.

        Args:
            dto (Partitioning): The partitioning DTO to be converted.

        Returns:
            Transform: The transform.
        """
        strategy = dto.strategy()
        if strategy is Partitioning.Strategy.IDENTITY:
            return Transforms.identity(cast(SingleFieldPartitioning, dto).field_name())
        if strategy is Partitioning.Strategy.YEAR:
            return Transforms.year(cast(SingleFieldPartitioning, dto).field_name())
        if strategy is Partitioning.Strategy.MONTH:
            return Transforms.month(cast(SingleFieldPartitioning, dto).field_name())
        if strategy is Partitioning.Strategy.DAY:
            return Transforms.day(cast(SingleFieldPartitioning, dto).field_name())
        if strategy is Partitioning.Strategy.HOUR:
            return Transforms.hour(cast(SingleFieldPartitioning, dto).field_name())
        if strategy is Partitioning.Strategy.BUCKET:
            bucket_partitioning_dto = cast(BucketPartitioningDTO, dto)
            return Transforms.bucket(
                bucket_partitioning_dto.num_buckets(),
                *bucket_partitioning_dto.field_names(),
            )
        if strategy is Partitioning.Strategy.TRUNCATE:
            truncate_partitioning_dto = cast(TruncatePartitioningDTO, dto)
            return Transforms.truncate(
                truncate_partitioning_dto.width(),
                truncate_partitioning_dto.field_name(),
            )
        if strategy is Partitioning.Strategy.LIST:
            list_partitioning_dto = cast(ListPartitioningDTO, dto)
            return Transforms.list(
                field_names=list_partitioning_dto.field_names(),
                assignments=[
                    cast(ListPartition, DTOConverters.from_dto(p))
                    for p in list_partitioning_dto.assignments()
                ],
            )
        if strategy is Partitioning.Strategy.RANGE:
            range_partitioning_dto = cast(RangePartitioningDTO, dto)
            return Transforms.range(
                range_partitioning_dto.field_name(),
                [
                    cast(RangePartition, DTOConverters.from_dto(p))
                    for p in range_partitioning_dto.assignments()
                ],
            )
        if strategy is Partitioning.Strategy.FUNCTION:
            function_partitioning_dto = cast(FunctionPartitioningDTO, dto)
            return Transforms.apply(
                function_partitioning_dto.function_name(),
                DTOConverters.from_function_args(function_partitioning_dto.args()),
            )
        raise IllegalArgumentException(f"Unsupported partitioning: {strategy}")

    @from_dto.register
    @staticmethod
    def _(dto: TableDTO) -> Table:
        """Converts a TableDTO to a Table.

        Args:
            dto (TableDTO): The table DTO to be converted.

        Returns:
            Table: The table.
        """

        class TableImpl(Table):  # pylint: disable=too-many-instance-attributes
            """A table implementation."""

            def __init__(
                self,
                name: str,
                columns: list[Column],
                partitioning: list[Transform],
                sort_order: list[SortOrder],
                distribution: Distribution,
                index: list[Index],
                comment: Optional[str],
                properties: dict[str, str],
                audit_info: Audit,
            ):
                self._name = name
                self._columns = columns
                self._partitioning = partitioning
                self._sort_order = sort_order
                self._distribution = distribution
                self._index = index
                self._comment = comment
                self._properties = properties
                self._audit_info = audit_info

            def name(self) -> str:
                return self._name

            def columns(self) -> list[Column]:
                return self._columns

            def partitioning(self) -> list[Transform]:
                return self._partitioning

            def sort_order(self) -> list[SortOrder]:
                return self._sort_order

            def distribution(self) -> Distribution:
                return self._distribution

            def index(self) -> list[Index]:
                return self._index

            def comment(self) -> Optional[str]:
                return self._comment

            def properties(self) -> dict[str, str]:
                return self._properties

            def audit_info(self) -> Audit:
                return self._audit_info

        return TableImpl(
            name=dto.name(),
            columns=DTOConverters.from_dtos(dto.columns()),
            partitioning=DTOConverters.from_dtos(dto.partitioning()),
            sort_order=DTOConverters.from_dtos(dto.sort_order()),
            distribution=DTOConverters.from_dto(dto.distribution()),
            index=DTOConverters.from_dtos(dto.index()),
            comment=dto.comment(),
            properties=dto.properties(),
            audit_info=dto.audit_info(),
        )

    @overload
    @staticmethod
    def from_dtos(dtos: list[ColumnDTO]) -> list[Column]: ...  # pragma: no cover

    @overload
    @staticmethod
    def from_dtos(dtos: list[IndexDTO]) -> list[Index]: ...  # pragma: no cover

    @overload
    @staticmethod
    def from_dtos(dtos: list[SortOrderDTO]) -> list[SortOrder]: ...  # pragma: no cover

    @overload
    @staticmethod
    def from_dtos(
        dtos: list[RepresentationDTO],
    ) -> list[Representation]: ...  # pragma: no cover

    @overload
    @staticmethod
    def from_dtos(dtos: list[Partitioning]) -> list[Transform]: ...  # pragma: no cover

    @staticmethod
    def from_dtos(dtos):
        """Converts a list of DTOs to the corresponding API objects.

        Args:
            dtos: The DTOs to be converted.

        Returns:
            The converted objects.
        """
        if not dtos:
            return []
        return [DTOConverters.from_dto(dto) for dto in dtos]

    @staticmethod
    def to_function_args(
        expressions: list[Expression],
    ) -> list[FunctionArg]:
        """Converts a list of Expressions to a list of FunctionArg DTOs.

        Args:
            expressions (list[Expression]): The expressions to be converted.

        Returns:
            list[FunctionArg]: The list of expression DTOs.
        """
        if not expressions:
            return []
        return [DTOConverters.to_function_arg(expr) for expr in expressions]

    @staticmethod
    def to_function_arg(expression: Expression) -> FunctionArg:
        """Converts an Expression to an FunctionArg DTO.

        Args:
            expression (Expression): The expression to be converted.

        Returns:
            FunctionArg: The expression DTO.
        """

        if isinstance(expression, FunctionArg):
            return cast(FunctionArg, expression)
        if isinstance(expression, Literal):
            if expression is Literals.NULL:
                return LiteralDTO.NULL
            return (
                LiteralDTO.builder()
                .with_value(
                    DTOConverters._literal_value_to_dto_string(
                        expression.value(), expression.data_type()
                    )
                )
                .with_data_type(expression.data_type())
                .build()
            )
        if isinstance(expression, FieldReference):
            return (
                FieldReferenceDTO.builder()
                .with_field_name(expression.field_name())
                .build()
            )
        if isinstance(expression, FunctionExpression):
            return (
                FuncExpressionDTO.builder()
                .with_function_name(expression.function_name())
                .with_function_args(
                    [
                        DTOConverters.to_function_arg(arg)
                        for arg in expression.arguments()
                    ]
                )
                .build()
            )
        if isinstance(expression, UnparsedExpression):
            return (
                UnparsedExpressionDTO.builder()
                .with_unparsed_expression(expression.unparsed_expression())
                .build()
            )
        raise IllegalArgumentException(
            f"Unsupported expression type: {expression.__class__.__name__}"
        )

    @singledispatchmethod
    @staticmethod
    def to_dto(obj) -> object:
        raise IllegalArgumentException(f"Unsupported type: {type(obj)}")

    @to_dto.register
    @staticmethod
    def _(obj: Partition) -> PartitionDTO:
        if isinstance(obj, RangePartition):
            range_partition = cast(RangePartition, obj)
            return RangePartitionDTO(
                name=range_partition.name(),
                upper=cast(
                    LiteralDTO, DTOConverters.to_function_arg(range_partition.upper())
                ),
                lower=cast(
                    LiteralDTO, DTOConverters.to_function_arg(range_partition.lower())
                ),
                properties=range_partition.properties(),
            )
        if isinstance(obj, IdentityPartition):
            identity_partition = cast(IdentityPartition, obj)
            return IdentityPartitionDTO(
                name=identity_partition.name(),
                values=[
                    cast(LiteralDTO, DTOConverters.to_function_arg(v))
                    for v in identity_partition.values()
                ],
                field_names=identity_partition.field_names(),
                properties=identity_partition.properties(),
            )
        if isinstance(obj, ListPartition):
            list_partition = cast(ListPartition, obj)
            return ListPartitionDTO(
                name=list_partition.name(),
                lists=[
                    [
                        cast(LiteralDTO, DTOConverters.to_function_arg(v))
                        for v in list_item
                    ]
                    for list_item in list_partition.lists()
                ],
                properties=list_partition.properties(),
            )
        raise IllegalArgumentException(
            f"Unsupported partition type: {obj.__class__.__name__}"
        )

    @to_dto.register
    @staticmethod
    def _(obj: Column) -> ColumnDTO:
        return (
            ColumnDTO.builder()
            .with_name(obj.name())
            .with_data_type(obj.data_type())
            .with_comment(obj.comment())
            .with_nullable(obj.nullable())
            .with_auto_increment(obj.auto_increment())
            .with_generated(obj.generated())
            .with_default_value(
                Column.DEFAULT_VALUE_NOT_SET
                if obj.default_value() is None
                or obj.default_value() is Column.DEFAULT_VALUE_NOT_SET
                else DTOConverters.to_function_arg(obj.default_value())
            )
            .with_initial_default_value(
                Column.INITIAL_DEFAULT_VALUE_NOT_SET
                if obj.initial_default_value() is None
                or obj.initial_default_value() is Column.INITIAL_DEFAULT_VALUE_NOT_SET
                else DTOConverters.to_function_arg(obj.initial_default_value())
            )
            .build()
        )

    @to_dto.register
    @staticmethod
    def _(obj: SortOrderDTO) -> SortOrderDTO:
        return obj

    @to_dto.register
    @staticmethod
    def _(obj: SortOrder) -> SortOrderDTO:
        return SortOrderDTO(
            sort_term=DTOConverters.to_function_arg(obj.expression()),
            direction=obj.direction(),
            null_ordering=obj.null_ordering(),
        )

    @to_dto.register
    @staticmethod
    def _(obj: IndexDTO) -> IndexDTO:
        return obj

    @to_dto.register
    @staticmethod
    def _(obj: Index) -> IndexDTO:
        return IndexDTO(
            index_type=obj.type(),
            name=obj.name(),
            field_names=obj.field_names(),
        )

    @to_dto.register
    @staticmethod
    def _(obj: RepresentationDTO) -> RepresentationDTO:
        return obj

    @to_dto.register
    @staticmethod
    def _(obj: SQLRepresentation) -> SQLRepresentationDTO:
        return SQLRepresentationDTO(_dialect=obj.dialect(), _sql=obj.sql())

    @to_dto.register
    @staticmethod
    def _(obj: Partitioning) -> Partitioning:
        return obj

    @to_dto.register
    @staticmethod
    def _(obj: Transform) -> Partitioning:
        if isinstance(obj, SingleFieldTransform):
            transform_class = DTOConverters._SINGLE_FIELD_TRANSFORM_TYPES.get(
                obj.name()
            )
            if transform_class is None:
                raise IllegalArgumentException(f"Unsupported transform: {obj.name()}")
            return transform_class(*obj.field_name())
        if isinstance(obj, Transforms.BucketTransform):
            bucket_transform = cast(Transforms.BucketTransform, obj)
            return BucketPartitioningDTO(
                bucket_transform.num_buckets(),
                *bucket_transform.field_names(),
            )
        if isinstance(obj, Transforms.TruncateTransform):
            truncate_transform = cast(Transforms.TruncateTransform, obj)
            return TruncatePartitioningDTO(
                truncate_transform.width(),
                truncate_transform.field_name(),
            )
        if isinstance(obj, Transforms.ListTransform):
            list_transform = cast(Transforms.ListTransform, obj)
            list_assignments: list[ListPartitionDTO] = [
                cast(ListPartitionDTO, DTOConverters.to_dto(assignment))
                for assignment in list_transform.assignments()
            ]
            return ListPartitioningDTO(
                field_names=list_transform.field_names(),
                assignments=list_assignments,
            )
        if isinstance(obj, Transforms.RangeTransform):
            range_transform = cast(Transforms.RangeTransform, obj)
            range_assignments: list[RangePartitionDTO] = [
                cast(RangePartitionDTO, DTOConverters.to_dto(assignment))
                for assignment in range_transform.assignments()
            ]
            return RangePartitioningDTO(
                field_name=range_transform.field_name(),
                assignments=range_assignments,
            )
        if isinstance(obj, Transforms.ApplyTransform):
            return FunctionPartitioningDTO(
                obj.name(), *DTOConverters.to_function_args(obj.arguments())
            )
        raise IllegalArgumentException(f"Unsupported transform: {obj.name()}")

    @to_dto.register
    @staticmethod
    def _(obj: Distribution) -> DistributionDTO:
        if obj is None or obj is Distributions.NONE:
            return DistributionDTO.NONE
        if isinstance(obj, DistributionDTO):
            return obj
        return DistributionDTO(
            strategy=obj.strategy(),
            number=obj.number(),
            args=[
                DTOConverters.to_function_arg(expression)
                for expression in obj.expressions()
            ],
        )

    @overload
    @staticmethod
    def to_dtos(dtos: list[Column]) -> list[ColumnDTO]: ...  # pragma: no cover

    @overload
    @staticmethod
    def to_dtos(dtos: list[Index]) -> list[IndexDTO]: ...  # pragma: no cover

    @overload
    @staticmethod
    def to_dtos(dtos: list[IndexDTO]) -> list[IndexDTO]: ...  # pragma: no cover

    @overload
    @staticmethod
    def to_dtos(dtos: list[SortOrder]) -> list[SortOrderDTO]: ...  # pragma: no cover

    @overload
    @staticmethod
    def to_dtos(dtos: list[SortOrderDTO]) -> list[SortOrderDTO]: ...  # pragma: no cover

    @overload
    @staticmethod
    def to_dtos(
        dtos: list[Representation],
    ) -> list[RepresentationDTO]: ...  # pragma: no cover

    @overload
    @staticmethod
    def to_dtos(
        dtos: list[RepresentationDTO],
    ) -> list[RepresentationDTO]: ...  # pragma: no cover

    @overload
    @staticmethod
    def to_dtos(dtos: list[Transform]) -> list[Partitioning]: ...  # pragma: no cover

    @overload
    @staticmethod
    def to_dtos(dtos: list[Partitioning]) -> list[Partitioning]: ...  # pragma: no cover

    @staticmethod
    def to_dtos(dtos):
        if not dtos:
            return []
        return [DTOConverters.to_dto(dto) for dto in dtos]

    @singledispatchmethod
    @staticmethod
    def _to_column_update_request(change) -> TableUpdateRequestBase:
        raise IllegalArgumentException(
            f"Unknown column change type: {change.__class__.__name__}"
        )

    @_to_column_update_request.register
    @staticmethod
    def _(change: AddColumn) -> TableUpdateRequestBase:
        default_value = (
            None
            if change.get_default_value() is None
            or change.get_default_value() == Column.DEFAULT_VALUE_NOT_SET
            else DTOConverters.to_function_arg(change.get_default_value())
        )
        return TableUpdateRequest.AddTableColumnRequest(
            _field_name=change.field_name(),
            _data_type=change.get_data_type(),
            _comment=change.get_comment(),
            _position=change.get_position(),
            _nullable=change.is_nullable(),
            _auto_increment=change.is_auto_increment(),
            _default_value=default_value,
        )

    @_to_column_update_request.register
    @staticmethod
    def _(change: RenameColumn) -> TableUpdateRequestBase:
        return TableUpdateRequest.RenameTableColumnRequest(
            _old_field_name=change.field_name(),
            _new_field_name=change.get_new_name(),
        )

    @_to_column_update_request.register
    @staticmethod
    def _(change: UpdateColumnDefaultValue) -> TableUpdateRequestBase:
        return TableUpdateRequest.UpdateTableColumnDefaultValueRequest(
            _field_name=change.field_name(),
            _new_default_value=DTOConverters.to_function_arg(
                change.get_new_default_value()
            ),
        )

    @_to_column_update_request.register
    @staticmethod
    def _(change: UpdateColumnType) -> TableUpdateRequestBase:
        return TableUpdateRequest.UpdateTableColumnTypeRequest(
            _field_name=change.field_name(),
            _new_type=change.get_new_data_type(),
        )

    @_to_column_update_request.register
    @staticmethod
    def _(change: UpdateColumnComment) -> TableUpdateRequestBase:
        return TableUpdateRequest.UpdateTableColumnCommentRequest(
            _field_name=change.field_name(),
            _new_comment=change.get_new_comment(),
        )

    @_to_column_update_request.register
    @staticmethod
    def _(change: UpdateColumnPosition) -> TableUpdateRequestBase:
        return TableUpdateRequest.UpdateTableColumnPositionRequest(
            _field_name=change.field_name(),
            _new_position=change.get_position(),
        )

    @_to_column_update_request.register
    @staticmethod
    def _(change: DeleteColumn) -> TableUpdateRequestBase:
        return TableUpdateRequest.DeleteTableColumnRequest(
            _field_name=change.field_name(),
            _if_exists=change.get_if_exists(),
        )

    @_to_column_update_request.register
    @staticmethod
    def _(change: UpdateColumnNullability) -> TableUpdateRequestBase:
        return TableUpdateRequest.UpdateTableColumnNullabilityRequest(
            _field_name=change.field_name(),
            _nullable=change.get_nullable(),
        )

    @_to_column_update_request.register
    @staticmethod
    def _(change: UpdateColumnAutoIncrement) -> TableUpdateRequestBase:
        return TableUpdateRequest.UpdateColumnAutoIncrementRequest(
            _field_name=change.field_name(),
            _auto_increment=change.is_auto_increment(),
        )

    @staticmethod
    def to_table_update_request(change) -> TableUpdateRequestBase:
        if isinstance(change, TableChange.RenameTable):
            rename_table = cast(TableChange.RenameTable, change)
            return TableUpdateRequest.RenameTableRequest(
                _new_name=rename_table.get_new_name(),
                _new_schema_name=rename_table.get_new_schema_name(),
            )

        if isinstance(change, TableChange.UpdateComment):
            return TableUpdateRequest.UpdateTableCommentRequest(
                _new_comment=cast(TableChange.UpdateComment, change).get_new_comment()
            )

        if isinstance(change, TableChange.SetProperty):
            set_property = cast(TableChange.SetProperty, change)
            return TableUpdateRequest.SetTablePropertyRequest(
                _prop=set_property.get_property(),
                _prop_value=set_property.get_value(),
            )

        if isinstance(change, TableChange.RemoveProperty):
            remove_property = cast(TableChange.RemoveProperty, change)
            return TableUpdateRequest.RemoveTablePropertyRequest(
                _property=remove_property.get_property()
            )

        if isinstance(change, TableChange.ColumnChange):
            return DTOConverters._to_column_update_request(change)

        if isinstance(change, TableChange.AddIndex):
            add_index = cast(TableChange.AddIndex, change)
            return TableUpdateRequest.AddTableIndexRequest(
                Indexes.of(
                    add_index.get_type(),
                    add_index.get_name(),
                    add_index.get_field_names(),
                ),
            )

        if isinstance(change, TableChange.DeleteIndex):
            delete_index = cast(TableChange.DeleteIndex, change)
            return TableUpdateRequest.DeleteTableIndexRequest(
                _name=delete_index.get_name(),
                _if_exists=delete_index.is_if_exists(),
            )

        raise IllegalArgumentException(
            f"Unknown change type: {change.__class__.__name__}"
        )

    @staticmethod
    def _is_binary_or_fixed(data_type) -> bool:
        return isinstance(data_type, (Types.BinaryType, Types.FixedType))

    @staticmethod
    def _literal_value_to_dto_string(value, data_type) -> Optional[str]:
        if value is None:
            return None
        # Match Java DTOConverters / #14609: 0x + lowercase hex for binary/fixed bytes.
        if DTOConverters._is_binary_or_fixed(data_type) and isinstance(
            value, (bytes, bytearray)
        ):
            return "0x" + bytes(value).hex()
        return str(value)

    @staticmethod
    def _decode_binary_hex(value: str, data_type):
        # Match Java DTOConverters: decode 0x-prefixed hex; keep unprefixed strings for
        # provider-specific interpretation (#14609).
        if not value.lower().startswith("0x"):
            return value
        hex_value = value[2:]
        try:
            decoded = bytes.fromhex(hex_value)
        except ValueError as exc:
            raise IllegalArgumentException(
                "Invalid binary/fixed literal value: use 0x followed by hexadecimal byte pairs"
            ) from exc
        if (
            isinstance(data_type, Types.FixedType)
            and len(decoded) != data_type.length()
        ):
            raise IllegalArgumentException(
                f"Fixed literal length mismatch: expected {data_type.length()} bytes, "
                f"got {len(decoded)}"
            )
        return decoded
