/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

//===----------------------------------------------------------------------===//
//                         DuckDB
//
// tsfile_extension.cpp
//
//===----------------------------------------------------------------------===//

#include "tsfile_extension.hpp"
#include "tsfile_copy.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/enums/expression_type.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/planner/expression/bound_between_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

#include "cwrapper/errno_define_c.h"
#define ArrowArray  TsFileArrowArray
#define ArrowSchema TsFileArrowSchema
#include "cwrapper/tsfile_cwrapper.h"
#undef ArrowSchema
#undef ArrowArray

#include <cmath>
#include <cstring>
#include <limits>

namespace duckdb {

namespace {

struct TsFileSchemaList {
	TableSchema *schemas = nullptr;
	uint32_t count = 0;

	~TsFileSchemaList() {
		tsfile_free_table_schema_array(schemas, count);
	}
};

struct TsFileExpressionDeleter {
	void operator()(ExpressionHandle expression) const {
		tsfile_expression_free(expression);
	}
};

using TsFileExpression = unique_ptr<void, TsFileExpressionDeleter>;

struct TsFileFilter {
	TsFileExpression expression;
	string display;
};

struct TsFileBindData : public TableFunctionData {
	string file_path;
	string table_name;
	vector<string> column_names;
	vector<TSDataType> column_types;
	vector<ColumnCategory> column_categories;
	// The SDK borrows unbound expressions and creates its own bindings per scan.
	// Bind data copies can safely share the immutable roots.
	shared_ptr<const TsFileFilter> tag_filter;
	shared_ptr<const TsFileFilter> field_filter;
	int64_t start_time = std::numeric_limits<int64_t>::min();
	int64_t end_time = std::numeric_limits<int64_t>::max();
	bool empty = false;

	unique_ptr<FunctionData> Copy() const override {
		auto result = make_uniq<TsFileBindData>();
		result->column_ids = column_ids;
		result->file_path = file_path;
		result->table_name = table_name;
		result->column_names = column_names;
		result->column_types = column_types;
		result->column_categories = column_categories;
		result->tag_filter = tag_filter;
		result->field_filter = field_filter;
		result->start_time = start_time;
		result->end_time = end_time;
		result->empty = empty;
		return std::move(result);
	}

	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<TsFileBindData>();
		return file_path == other.file_path && table_name == other.table_name && column_names == other.column_names &&
		       column_types == other.column_types && column_categories == other.column_categories &&
		       start_time == other.start_time && end_time == other.end_time && empty == other.empty &&
		       tag_filter == other.tag_filter && field_filter == other.field_filter;
	}
};

struct TsFileScanState : public GlobalTableFunctionState {
	TsFileReader reader = nullptr;
	ResultSet result_set = nullptr;
	TsFileArrowArray current_array {};
	TsFileArrowSchema current_schema {};
	vector<idx_t> arrow_child_for_output;
	vector<TSDataType> output_types;
	bool finished = false;

	idx_t MaxThreads() const override {
		return 1;
	}

	void ReleaseArrowBatch() {
		if (current_array.release) {
			current_array.release(&current_array);
		}
		if (current_schema.release) {
			current_schema.release(&current_schema);
		}
	}

	~TsFileScanState() override {
		ReleaseArrowBatch();
		if (result_set) {
			free_tsfile_result_set(&result_set);
		}
		if (reader) {
			tsfile_reader_close(reader);
			reader = nullptr;
		}
	}
};

#ifdef TSFILE_DUCKDB_V2
using TsFileColumnName = Identifier;
#else
using TsFileColumnName = string;
#endif

static const Value &ConstantValue(const Expression &expr) {
	auto &constant = expr.Cast<BoundConstantExpression>();
#ifdef TSFILE_DUCKDB_V2
	return constant.GetValue();
#else
	return constant.value;
#endif
}

static const LogicalType &ExpressionReturnType(const Expression &expr) {
#ifdef TSFILE_DUCKDB_V2
	return expr.GetReturnType();
#else
	return expr.return_type;
#endif
}

template <class T>
static const vector<unique_ptr<Expression>> &FilterChildren(const T &expr) {
#ifdef TSFILE_DUCKDB_V2
	return expr.GetChildren();
#else
	return expr.children;
#endif
}

static bool TryGetTsFileColumnIndex(const Expression &expression, const LogicalGet &get, idx_t &column_index) {
	if (expression.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		return false;
	}
	auto &column = expression.Cast<BoundColumnRefExpression>();
#ifdef TSFILE_DUCKDB_V2
	auto &binding = column.Binding();
	auto depth = column.Depth();
#else
	auto &binding = column.binding;
	auto depth = column.depth;
#endif
	if (depth != 0 || binding.table_index != get.table_index || binding.column_index >= get.GetColumnIds().size()) {
		return false;
	}
	auto &projected_column = get.GetColumnIds()[binding.column_index];
	if (!projected_column.HasPrimaryIndex() || projected_column.IsVirtualColumn()) {
		return false;
	}
	column_index = projected_column.GetPrimaryIndex();
	return true;
}

// Normalize comparisons and ranges before deciding whether a predicate belongs
// to the time axis, the device filter or the value filter.
struct TsFileComparison {
	const Expression *column;
	const Expression *value;
	ExpressionType op;
	const Expression *upper;
	ExpressionType upper_op;
};

static TsFileComparison GetComparison(const Expression &expr) {
	TsFileComparison result {};
#ifdef TSFILE_DUCKDB_V2
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return result;
	}
	auto &fn = expr.Cast<BoundFunctionExpression>();
	if (fn.GetExpressionType() == ExpressionType::COMPARE_BETWEEN && BoundBetweenExpression::HasValidBindData(fn)) {
		return {&BoundBetweenExpression::Input(fn), &BoundBetweenExpression::LowerBound(fn),
		        BoundBetweenExpression::LowerComparisonType(fn), &BoundBetweenExpression::UpperBound(fn),
		        BoundBetweenExpression::UpperComparisonType(fn)};
	}
	if (!BoundComparisonExpression::IsComparison(fn)) {
		return result;
	}
	result.column = &BoundComparisonExpression::Left(fn);
	result.value = &BoundComparisonExpression::Right(fn);
#else
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_BETWEEN) {
		auto &between = expr.Cast<BoundBetweenExpression>();
		return {between.input.get(), between.lower.get(), between.LowerComparisonType(), between.upper.get(),
		        between.UpperComparisonType()};
	}
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_COMPARISON) {
		return result;
	}
	auto &cmp = expr.Cast<BoundComparisonExpression>();
	result.column = cmp.left.get();
	result.value = cmp.right.get();
#endif
	result.op = expr.GetExpressionType();
	if (result.column->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
		std::swap(result.column, result.value);
		result.op = FlipComparisonExpression(result.op);
	}
	return result;
}

static bool TryGetTimeConstant(const Expression &expr, int64_t &result) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
		return false;
	}
	auto &value = ConstantValue(expr);
	if (value.IsNull() || value.type() != LogicalType::BIGINT) {
		return false;
	}
	result = BigIntValue::Get(value);
	return true;
}

static bool ApplyTimeComparison(TsFileBindData &bind_data, ExpressionType comparison, int64_t value) {
	switch (comparison) {
	case ExpressionType::COMPARE_EQUAL:
		bind_data.start_time = MaxValue(bind_data.start_time, value);
		bind_data.end_time = MinValue(bind_data.end_time, value);
		break;
	case ExpressionType::COMPARE_GREATERTHAN:
		if (value == std::numeric_limits<int64_t>::max()) {
			bind_data.empty = true;
		} else {
			bind_data.start_time = MaxValue(bind_data.start_time, value + 1);
		}
		break;
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		bind_data.start_time = MaxValue(bind_data.start_time, value);
		break;
	case ExpressionType::COMPARE_LESSTHAN:
		if (value == std::numeric_limits<int64_t>::min()) {
			bind_data.empty = true;
		} else {
			bind_data.end_time = MinValue(bind_data.end_time, value - 1);
		}
		break;
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		bind_data.end_time = MinValue(bind_data.end_time, value);
		break;
	default:
		return false;
	}
	bind_data.empty = bind_data.empty || bind_data.start_time > bind_data.end_time;
	return true;
}

static bool TryPushdownTimeComparison(const LogicalGet &get, TsFileBindData &bind, const Expression &expr) {
	auto cmp = GetComparison(expr);
	idx_t index;
	int64_t lower, upper;
	if (!cmp.column || !TryGetTsFileColumnIndex(*cmp.column, get, index) || index != 0 ||
	    !TryGetTimeConstant(*cmp.value, lower) || (cmp.upper && !TryGetTimeConstant(*cmp.upper, upper))) {
		return false;
	}
	return ApplyTimeComparison(bind, cmp.op, lower) && (!cmp.upper || ApplyTimeComparison(bind, cmp.upper_op, upper));
}

// On failure the SDK leaves both children with the caller. In particular, keep
// an existing AND tree intact if adding a predicate exceeds the SDK depth limit.
static bool CombineFilters(TsFileExpression &left, TsFileExpression right, bool is_or = false) {
	if (!right) {
		return false;
	}
	if (!left) {
		left = std::move(right);
		return true;
	}
	auto parent =
	    is_or ? tsfile_expression_or(left.get(), right.get()) : tsfile_expression_and(left.get(), right.get());
	if (!parent) {
		return false;
	}
	left.release();
	right.release();
	left.reset(parent);
	return true;
}

static TsFileExpression NegateFilter(TsFileExpression child) {
	if (!child) {
		return nullptr;
	}
	auto parent = tsfile_expression_not(child.get());
	if (parent) {
		child.release();
	}
	return TsFileExpression(parent);
}

static bool TryGetLiteral(const Expression &expression, const LogicalType &type, ExpressionLiteral &literal) {
	if (expression.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
		return false;
	}
	auto &value = ConstantValue(expression);
	if (value.IsNull() || value.type() != type) {
		return false;
	}
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
		literal.type = TS_DATATYPE_BOOLEAN;
		literal.value.boolean = BooleanValue::Get(value);
		return true;
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
		literal.type = TS_DATATYPE_INT64;
		literal.value.integer =
		    type.id() == LogicalTypeId::INTEGER ? IntegerValue::Get(value) : BigIntValue::Get(value);
		return true;
	case LogicalTypeId::DATE: {
		auto date = DateValue::Get(value);
		if (date == date_t::infinity() || date == date_t::ninfinity()) {
			return false;
		}
		int32_t year, month, day;
		Date::Convert(date, year, month, day);
		// TsFile compares the packed YYYYMMDD value, not Arrow epoch days.
		if (year < 1 || year > 9999) {
			return false;
		}
		literal.type = TS_DATATYPE_INT64;
		literal.value.integer = year * 10000 + month * 100 + day;
		return true;
	}
	case LogicalTypeId::TIMESTAMP_NS:
		literal.type = TS_DATATYPE_INT64;
		literal.value.integer = TimestampNSValue::Get(value).value;
		return true;
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
		literal.type = TS_DATATYPE_DOUBLE;
		literal.value.real = type.id() == LogicalTypeId::FLOAT ? FloatValue::Get(value) : DoubleValue::Get(value);
		return !std::isnan(literal.value.real);
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::BLOB: {
		auto &bytes = StringValue::Get(value);
		literal.type = TS_DATATYPE_STRING;
		literal.value.string = bytes.c_str();
		literal.string_length = bytes.size();
		return true;
	}
	default:
		return false;
	}
}

static TsFileExpression CreateLeaf(const string &name, ExpressionOp op, const ExpressionLiteral *literal) {
	ExpressionHandle result = nullptr;
	tsfile_expression_create(name.c_str(), op, literal, &result);
	return TsFileExpression(result);
}

static TsFileExpression CreateComparison(const string &name, ExpressionType type, const ExpressionLiteral &literal) {
	// DuckDB orders NaN above all other values. For a non-NaN literal the
	// complement of <= (or <) preserves that order and still excludes NULL.
	const bool floating = literal.type == TS_DATATYPE_DOUBLE;
	switch (type) {
	case ExpressionType::COMPARE_EQUAL:
		return CreateLeaf(name, TS_OPERATOR_EQ, &literal);
	case ExpressionType::COMPARE_NOTEQUAL:
		return CreateLeaf(name, TS_OPERATOR_NEQ, &literal);
	case ExpressionType::COMPARE_LESSTHAN:
		return CreateLeaf(name, TS_OPERATOR_LT, &literal);
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return CreateLeaf(name, TS_OPERATOR_LTEQ, &literal);
	case ExpressionType::COMPARE_GREATERTHAN:
		return floating ? NegateFilter(CreateLeaf(name, TS_OPERATOR_LTEQ, &literal))
		                : CreateLeaf(name, TS_OPERATOR_GT, &literal);
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		return floating ? NegateFilter(CreateLeaf(name, TS_OPERATOR_LT, &literal))
		                : CreateLeaf(name, TS_OPERATOR_GTEQ, &literal);
	default:
		return nullptr;
	}
}

// A subtree must translate in full to one category. In particular, a mixed
// TAG/FIELD disjunction cannot be separated into two independent scan filters.
struct TsFileFilterBuilder {
	const LogicalGet &get;
	const TsFileBindData &bind;
	ColumnCategory category;

	const string *Column(const Expression &expr) const {
		idx_t index;
		if (!TryGetTsFileColumnIndex(expr, get, index) || index == 0 || index >= bind.column_names.size() ||
		    bind.column_categories[index] != category) {
			return nullptr;
		}
		return &bind.column_names[index];
	}

	// TAG ranges use UTF-16 ordering in TsFile. Comparisons to a literal
	// containing U+E000 or higher can disagree with DuckDB's UTF-8 order.
	bool CompatibleOrder(const ExpressionLiteral &literal) const {
		if (category != TAG) {
			return true;
		}
		for (size_t i = 0; i < literal.string_length; i++) {
			if (static_cast<unsigned char>(literal.value.string[i]) >= 0xee) {
				return false;
			}
		}
		return true;
	}

	TsFileExpression BuildIn(const BoundOperatorExpression &op) const {
		auto &children = FilterChildren(op);
		if (category != FIELD || children.size() < 2 || children.size() > TSFILE_MAX_EXPRESSION_DEPTH) {
			return nullptr;
		}
		auto &column = *children[0];
		auto name = Column(column);
		if (!name) {
			return nullptr;
		}
		TsFileExpression result;
		for (idx_t i = 1; i < children.size(); i++) {
			ExpressionLiteral literal {};
			if (!TryGetLiteral(*children[i], ExpressionReturnType(column), literal) ||
			    !CombineFilters(result, CreateLeaf(*name, TS_OPERATOR_EQ, &literal), true)) {
				return nullptr;
			}
		}
		if (op.GetExpressionType() == ExpressionType::COMPARE_NOT_IN) {
			return NegateFilter(std::move(result));
		}
		return result;
	}

	TsFileExpression Build(const Expression &expr) const {
		auto cmp = GetComparison(expr);
		if (cmp.column) {
			auto name = Column(*cmp.column);
			auto &type = ExpressionReturnType(*cmp.column);
			ExpressionLiteral lower {}, upper {};
			if (!name || !TryGetLiteral(*cmp.value, type, lower)) {
				return nullptr;
			}
			if (cmp.op != ExpressionType::COMPARE_EQUAL && cmp.op != ExpressionType::COMPARE_NOTEQUAL &&
			    !CompatibleOrder(lower)) {
				return nullptr;
			}
			if (!cmp.upper) {
				return CreateComparison(*name, cmp.op, lower);
			}
			if (!TryGetLiteral(*cmp.upper, type, upper) || !CompatibleOrder(upper)) {
				return nullptr;
			}
			if (cmp.op == ExpressionType::COMPARE_GREATERTHANOREQUALTO &&
			    cmp.upper_op == ExpressionType::COMPARE_LESSTHANOREQUALTO) {
				ExpressionHandle result = nullptr;
				tsfile_expression_between(name->c_str(), &lower, &upper, false, &result);
				return TsFileExpression(result);
			}
			auto result = CreateComparison(*name, cmp.op, lower);
			if (!result || !CombineFilters(result, CreateComparison(*name, cmp.upper_op, upper))) {
				return nullptr;
			}
			return result;
		}
		switch (expr.GetExpressionClass()) {
		case ExpressionClass::BOUND_COLUMN_REF: {
			// DuckDB simplifies boolean_field = TRUE to the column itself.
			auto name = Column(expr);
			if (!name || ExpressionReturnType(expr) != LogicalType::BOOLEAN) {
				return nullptr;
			}
			ExpressionLiteral literal {};
			literal.type = TS_DATATYPE_BOOLEAN;
			literal.value.boolean = true;
			return CreateLeaf(*name, TS_OPERATOR_EQ, &literal);
		}
		case ExpressionClass::BOUND_OPERATOR: {
			auto &op = expr.Cast<BoundOperatorExpression>();
			if (op.GetExpressionType() == ExpressionType::COMPARE_IN ||
			    op.GetExpressionType() == ExpressionType::COMPARE_NOT_IN) {
				return BuildIn(op);
			}
			auto &children = FilterChildren(op);
			if (children.size() != 1) {
				return nullptr;
			}
			auto &child = *children[0];
			if (op.GetExpressionType() == ExpressionType::OPERATOR_NOT && category == FIELD) {
				return NegateFilter(Build(child));
			}
			auto name = Column(child);
			if (!name) {
				return nullptr;
			}
			if (op.GetExpressionType() == ExpressionType::OPERATOR_IS_NULL) {
				return CreateLeaf(*name, TS_OPERATOR_IS_NULL, nullptr);
			}
			if (op.GetExpressionType() == ExpressionType::OPERATOR_IS_NOT_NULL) {
				return CreateLeaf(*name, TS_OPERATOR_IS_NOT_NULL, nullptr);
			}
			return nullptr;
		}
		case ExpressionClass::BOUND_CONJUNCTION: {
			auto &conjunction = expr.Cast<BoundConjunctionExpression>();
			TsFileExpression result;
			for (auto &child : FilterChildren(conjunction)) {
				if (!CombineFilters(result, Build(*child),
				                    expr.GetExpressionType() == ExpressionType::CONJUNCTION_OR)) {
					return nullptr;
				}
			}
			return result;
		}
		default:
			return nullptr;
		}
	}
};

static void TsFileComplexFilterPushdown(ClientContext &, LogicalGet &get, FunctionData *bind_data_p,
                                        vector<unique_ptr<Expression>> &filters) {
	auto &bind = bind_data_p->Cast<TsFileBindData>();
	for (idx_t i = 0; i < filters.size();) {
		if (TryPushdownTimeComparison(get, bind, *filters[i])) {
			filters.erase_at(i);
		} else {
			i++;
		}
	}
	for (auto category : {TAG, FIELD}) {
		auto &target = category == TAG ? bind.tag_filter : bind.field_filter;
		if (target) {
			continue;
		}
		TsFileFilterBuilder builder {get, bind, category};
		auto filter = make_shared_ptr<TsFileFilter>();
		for (idx_t i = 0; i < filters.size();) {
			if (!CombineFilters(filter->expression, builder.Build(*filters[i]))) {
				i++;
				continue;
			}
			if (!filter->display.empty()) {
				filter->display += " AND ";
			}
			filter->display += filters[i]->ToString();
			filters.erase_at(i);
		}
		if (filter->expression) {
			target = std::move(filter);
		}
	}
}

static InsertionOrderPreservingMap<string> TsFileToString(TableFunctionToStringInput &input) {
	auto &bind_data = input.bind_data->Cast<TsFileBindData>();
	InsertionOrderPreservingMap<string> result;
	result["File"] = bind_data.file_path;
	result["Table"] = bind_data.table_name;
	if (bind_data.empty) {
		result["Time Range"] = "empty";
	} else if (bind_data.start_time != std::numeric_limits<int64_t>::min() ||
	           bind_data.end_time != std::numeric_limits<int64_t>::max()) {
		result["Time Range"] = StringUtil::Format("[%lld, %lld]", bind_data.start_time, bind_data.end_time);
	}
	if (bind_data.tag_filter) {
		result["TAG Filter"] = bind_data.tag_filter->display;
	}
	if (bind_data.field_filter) {
		result["FIELD Filter"] = bind_data.field_filter->display;
	}
	return result;
}

static LogicalType ToDuckDBType(TSDataType type) {
	switch (type) {
	case TS_DATATYPE_BOOLEAN:
		return LogicalType::BOOLEAN;
	case TS_DATATYPE_INT32:
		return LogicalType::INTEGER;
	case TS_DATATYPE_INT64:
		return LogicalType::BIGINT;
	case TS_DATATYPE_FLOAT:
		return LogicalType::FLOAT;
	case TS_DATATYPE_DOUBLE:
		return LogicalType::DOUBLE;
	case TS_DATATYPE_TEXT:
	case TS_DATATYPE_STRING:
		return LogicalType::VARCHAR;
	case TS_DATATYPE_TIMESTAMP:
		return LogicalType::TIMESTAMP_NS;
	case TS_DATATYPE_DATE:
		return LogicalType::DATE;
	case TS_DATATYPE_BLOB:
		return LogicalType::BLOB;
	default:
		throw NotImplementedException("Unsupported TsFile data type: %d", static_cast<int>(type));
	}
}

static unique_ptr<FunctionData> TsFileScanBind(ClientContext &, TableFunctionBindInput &input,
                                               vector<LogicalType> &return_types, vector<TsFileColumnName> &names) {
	if (input.inputs[0].IsNull() || input.inputs[1].IsNull()) {
		throw BinderException("read_tsfile path and table arguments cannot be NULL");
	}

	auto result = make_uniq<TsFileBindData>();
	result->file_path = StringValue::Get(input.inputs[0]);
	result->table_name = StringUtil::Lower(StringValue::Get(input.inputs[1]));

	ERRNO error = RET_OK;
	TsFileReader reader = tsfile_reader_new(result->file_path.c_str(), &error);
	if (!reader || error != RET_OK) {
		if (reader) {
			tsfile_reader_close(reader);
		}
		throw IOException("Could not open TsFile '%s' (TsFile error %d)", result->file_path, error);
	}

	TsFileSchemaList schema_list;
	schema_list.schemas = tsfile_reader_get_all_table_schemas(reader, &schema_list.count);
	tsfile_reader_close(reader);

	const TableSchema *selected_schema = nullptr;
	for (uint32_t i = 0; i < schema_list.count; i++) {
		if (schema_list.schemas[i].table_name &&
		    StringUtil::Lower(schema_list.schemas[i].table_name) == result->table_name) {
			selected_schema = &schema_list.schemas[i];
			break;
		}
	}
	if (!selected_schema) {
		throw BinderException("Table '%s' was not found in TsFile '%s'", result->table_name, result->file_path);
	}

	// The table query result always prepends the global time axis. It remains a
	// BIGINT because the TsFile format deliberately leaves its unit to the
	// protocol using the file.
	names.emplace_back("time");
	return_types.emplace_back(LogicalType::BIGINT);
	result->column_names.emplace_back("time");
	result->column_types.emplace_back(TS_DATATYPE_INT64);
	result->column_categories.emplace_back(FIELD);

	for (int i = 0; i < selected_schema->column_num; i++) {
		auto &column = selected_schema->column_schemas[i];
		if (!column.column_name) {
			throw InvalidInputException("TsFile table '%s' contains a column without a name", result->table_name);
		}
		names.emplace_back(column.column_name);
		return_types.emplace_back(ToDuckDBType(column.data_type));
		result->column_names.emplace_back(column.column_name);
		result->column_types.emplace_back(column.data_type);
		result->column_categories.emplace_back(column.column_category);
	}

	return std::move(result);
}

static unique_ptr<GlobalTableFunctionState> TsFileScanInit(ClientContext &, TableFunctionInitInput &input) {
	auto &bind_data = input.bind_data->Cast<TsFileBindData>();
	auto state = make_uniq<TsFileScanState>();
	if (bind_data.empty) {
		state->finished = true;
		return std::move(state);
	}

	ERRNO error = RET_OK;
	state->reader = tsfile_reader_new(bind_data.file_path.c_str(), &error);
	if (!state->reader || error != RET_OK) {
		throw IOException("Could not open TsFile '%s' (TsFile error %d)", bind_data.file_path, error);
	}

	vector<string> query_columns;
	for (auto column_id : input.column_ids) {
		if (column_id == COLUMN_IDENTIFIER_ROW_ID) {
			state->arrow_child_for_output.emplace_back(DConstants::INVALID_INDEX);
			state->output_types.emplace_back(TS_DATATYPE_INVALID);
			continue;
		}
		if (column_id >= bind_data.column_names.size()) {
			throw InternalException("Invalid projected read_tsfile column index");
		}
		state->output_types.emplace_back(bind_data.column_types[column_id]);
		if (column_id == 0) {
			state->arrow_child_for_output.emplace_back(0);
		} else {
			query_columns.emplace_back(bind_data.column_names[column_id]);
			state->arrow_child_for_output.emplace_back(query_columns.size());
		}
	}

	// TsFile needs one physical measurement to drive its time-ordered scan.
	// This also covers SELECT time and SELECT count(*) projections.
	if (query_columns.empty()) {
		if (bind_data.column_names.size() <= 1) {
			throw InvalidInputException("TsFile table '%s' has no measurement columns", bind_data.table_name);
		}
		query_columns.emplace_back(bind_data.column_names[1]);
	}

	vector<char *> query_column_ptrs;
	query_column_ptrs.reserve(query_columns.size());
	for (auto &column : query_columns) {
		query_column_ptrs.emplace_back(const_cast<char *>(column.c_str()));
	}

	state->result_set = tsfile_query_table_with_filters(
	    state->reader, bind_data.table_name.c_str(), query_column_ptrs.data(),
	    static_cast<uint32_t>(query_column_ptrs.size()), bind_data.start_time, bind_data.end_time, 0, -1,
	    bind_data.tag_filter ? bind_data.tag_filter->expression.get() : nullptr,
	    bind_data.field_filter ? bind_data.field_filter->expression.get() : nullptr,
	    static_cast<int>(STANDARD_VECTOR_SIZE), &error);
	if (!state->result_set || error != RET_OK) {
		throw IOException("Could not query table '%s' in TsFile '%s' (TsFile error %d)", bind_data.table_name,
		                  bind_data.file_path, error);
	}

	return std::move(state);
}

static bool ArrowValueIsValid(const TsFileArrowArray &array, idx_t row) {
	if (!array.buffers[0]) {
		return true;
	}
	auto validity = static_cast<const uint8_t *>(array.buffers[0]);
	auto source_row = static_cast<idx_t>(array.offset) + row;
	return validity[source_row / 8] & static_cast<uint8_t>(1U << (source_row & 7U));
}

template <class T>
static T *MutableData(Vector &output) {
#ifdef TSFILE_DUCKDB_V2
	return FlatVector::GetDataMutable<T>(output);
#else
	return FlatVector::GetData<T>(output);
#endif
}

template <class SOURCE, class TARGET = SOURCE>
static void CopyFixedWidth(const TsFileArrowArray &array, Vector &output, idx_t count) {
	auto source = static_cast<const SOURCE *>(array.buffers[1]) + array.offset;
	auto target = MutableData<TARGET>(output);
	for (idx_t row = 0; row < count; row++) {
		target[row] = TARGET(source[row]);
	}
}

static void CopyArrowColumn(const TsFileArrowArray &array, TSDataType type, Vector &output, idx_t count) {
#ifdef TSFILE_DUCKDB_V2
	auto &validity = FlatVector::ValidityMutable(output);
#else
	auto &validity = FlatVector::Validity(output);
#endif
	validity.SetAllValid(count);
	for (idx_t row = 0; row < count; row++) {
		if (!ArrowValueIsValid(array, row)) {
			validity.SetInvalid(row);
		}
	}

	switch (type) {
	case TS_DATATYPE_BOOLEAN: {
		auto source = static_cast<const uint8_t *>(array.buffers[1]);
		auto target = MutableData<bool>(output);
		for (idx_t row = 0; row < count; row++) {
			auto source_row = static_cast<idx_t>(array.offset) + row;
			target[row] = source[source_row / 8] & static_cast<uint8_t>(1U << (source_row & 7U));
		}
		break;
	}
	case TS_DATATYPE_INT32:
		CopyFixedWidth<int32_t>(array, output, count);
		break;
	case TS_DATATYPE_INT64:
		CopyFixedWidth<int64_t>(array, output, count);
		break;
	case TS_DATATYPE_FLOAT:
		CopyFixedWidth<float>(array, output, count);
		break;
	case TS_DATATYPE_DOUBLE:
		CopyFixedWidth<double>(array, output, count);
		break;
	case TS_DATATYPE_TIMESTAMP:
		CopyFixedWidth<int64_t, timestamp_ns_t>(array, output, count);
		break;
	case TS_DATATYPE_DATE:
		CopyFixedWidth<int32_t, date_t>(array, output, count);
		break;
	case TS_DATATYPE_TEXT:
	case TS_DATATYPE_STRING:
	case TS_DATATYPE_BLOB: {
		auto offsets = static_cast<const int32_t *>(array.buffers[1]);
		auto data = static_cast<const char *>(array.buffers[2]);
		auto target = MutableData<string_t>(output);
		for (idx_t row = 0; row < count; row++) {
			if (!ArrowValueIsValid(array, row)) {
				continue;
			}
			auto source_row = static_cast<idx_t>(array.offset) + row;
			auto begin = offsets[source_row];
			auto length = offsets[source_row + 1] - begin;
			target[row] = StringVector::AddStringOrBlob(output, data + begin, NumericCast<idx_t>(length));
		}
		break;
	}
	default:
		throw InternalException("Unexpected TsFile output type: %d", static_cast<int>(type));
	}
}

static void TsFileScanFunction(ClientContext &, TableFunctionInput &input, DataChunk &output) {
	auto &state = input.global_state->Cast<TsFileScanState>();
	if (state.finished) {
		return;
	}
	state.ReleaseArrowBatch();

	ERRNO error =
	    tsfile_result_set_get_next_tsblock_as_arrow(state.result_set, &state.current_array, &state.current_schema);
	if (error == RET_NO_MORE_DATA) {
		state.finished = true;
		return;
	}
	if (error != RET_OK) {
		throw IOException("TsFile batch scan failed (TsFile error %d)", error);
	}

	auto count = NumericCast<idx_t>(state.current_array.length);
	if (count > STANDARD_VECTOR_SIZE) {
		throw InternalException("TsFile returned a batch larger than DuckDB's standard vector size");
	}
	if (state.arrow_child_for_output.size() != output.ColumnCount()) {
		throw InternalException("read_tsfile projection mapping does not match the output chunk");
	}

#ifdef TSFILE_DUCKDB_V2
	output.SetChildCardinality(count);
#else
	output.SetCardinality(count);
#endif
	for (idx_t output_column = 0; output_column < state.arrow_child_for_output.size(); output_column++) {
		auto arrow_child = state.arrow_child_for_output[output_column];
		if (arrow_child == DConstants::INVALID_INDEX) {
			continue;
		}
		if (arrow_child >= static_cast<idx_t>(state.current_array.n_children)) {
			throw InternalException("TsFile Arrow batch is missing a projected column");
		}
		CopyArrowColumn(*state.current_array.children[arrow_child], state.output_types[output_column],
		                output.data[output_column], count);
	}
}

static void LoadInternal(ExtensionLoader &loader) {
	loader.SetDescription("Read and write Apache TsFile table-model files with DuckDB SQL");

	TableFunction read_tsfile("read_tsfile", {LogicalType::VARCHAR, LogicalType::VARCHAR}, TsFileScanFunction,
	                          TsFileScanBind, TsFileScanInit);
	read_tsfile.projection_pushdown = true;
	read_tsfile.pushdown_complex_filter = TsFileComplexFilterPushdown;
	read_tsfile.to_string = TsFileToString;
	loader.RegisterFunction(read_tsfile);
	RegisterTsFileCopyFunction(loader);
}

} // namespace

void TsfileExtension::Load(ExtensionLoader &loader) {
	LoadInternal(loader);
}

std::string TsfileExtension::Name() {
	return "tsfile";
}

std::string TsfileExtension::Version() const {
#ifdef EXT_VERSION_TSFILE
	return EXT_VERSION_TSFILE;
#else
	return "0.2.0";
#endif
}

} // namespace duckdb

extern "C" {

DUCKDB_CPP_EXTENSION_ENTRY(tsfile, loader) { // NOLINT
	duckdb::LoadInternal(loader);
}
}
