//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/serializer/deserialize_observer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

namespace duckdb {

//! Instrumentation: told where each property read by a BinaryDeserializer begins and ends
class DeserializeObserver {
public:
	virtual ~DeserializeObserver() = default;
	virtual void OnPropertyBegin(const char *tag) = 0;
	virtual void OnPropertyEnd() = 0;
};

} // namespace duckdb
