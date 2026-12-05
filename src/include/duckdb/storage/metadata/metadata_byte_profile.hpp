//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/metadata/metadata_byte_profile.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/serializer/deserialize_observer.hpp"
#include "duckdb/storage/metadata/metadata_reader.hpp"

namespace duckdb {

//! Instrumentation: attributes the bytes a MetadataReader serves to the property paths being deserialized.
//! Bytes of a property are inclusive of its nested properties; per root, the item count and total bytes are kept.
class MetadataByteProfile : public DeserializeObserver {
public:
	struct Node {
		string tag;
		idx_t parent;
		unordered_map<const char *, idx_t> children;
		unordered_map<string, idx_t> manual_children;
		idx_t bytes = 0;
		idx_t count = 0;
	};

	vector<Node> nodes;
	vector<string> root_names;
	unordered_map<string, idx_t> roots;

	void SetRoot(const string &name) {
		auto entry = roots.find(name);
		if (entry != roots.end()) {
			current_root = entry->second;
			return;
		}
		Node node;
		node.tag = name;
		node.parent = DConstants::INVALID_INDEX;
		nodes.push_back(std::move(node));
		current_root = nodes.size() - 1;
		roots[name] = current_root;
		root_names.push_back(name);
	}
	void SetReader(MetadataReader &reader_p) {
		reader = &reader_p;
	}
	//! One structure under the current root took this many bytes
	void AddItem(idx_t bytes) {
		nodes[current_root].bytes += bytes;
		nodes[current_root].count++;
	}
	//! Bytes of a raw (not serializer-written) part under the current root
	void AddManual(const string &tag, idx_t bytes, idx_t count = 1) {
		auto &children = nodes[current_root].manual_children;
		auto entry = children.find(tag);
		idx_t idx;
		if (entry == children.end()) {
			idx = NewNode(tag, current_root);
			nodes[current_root].manual_children[tag] = idx;
		} else {
			idx = entry->second;
		}
		nodes[idx].bytes += bytes;
		nodes[idx].count += count;
	}

	void OnPropertyBegin(const char *tag) override {
		auto parent = stack.empty() ? current_root : stack.back().first;
		auto entry = nodes[parent].children.find(tag);
		idx_t idx;
		if (entry == nodes[parent].children.end()) {
			idx = NewNode(tag, parent);
			nodes[parent].children[tag] = idx;
		} else {
			idx = entry->second;
		}
		stack.emplace_back(idx, reader->GetBytesRead());
	}
	void OnPropertyEnd() override {
		auto top = stack.back();
		stack.pop_back();
		nodes[top.first].bytes += reader->GetBytesRead() - top.second;
		nodes[top.first].count++;
	}

	//! The path of a node below its root, tags joined with '/'
	string Path(idx_t idx) const {
		string result;
		while (nodes[idx].parent != DConstants::INVALID_INDEX) {
			result = result.empty() ? nodes[idx].tag : nodes[idx].tag + "/" + result;
			idx = nodes[idx].parent;
		}
		return result;
	}
	//! The root a node belongs to
	string RootName(idx_t idx) const {
		while (nodes[idx].parent != DConstants::INVALID_INDEX) {
			idx = nodes[idx].parent;
		}
		return nodes[idx].tag;
	}
	idx_t Depth(idx_t idx) const {
		idx_t depth = 0;
		while (nodes[idx].parent != DConstants::INVALID_INDEX) {
			depth++;
			idx = nodes[idx].parent;
		}
		return depth;
	}

private:
	idx_t current_root = 0;
	optional_ptr<MetadataReader> reader;
	vector<pair<idx_t, idx_t>> stack;

	idx_t NewNode(const string &tag, idx_t parent) {
		Node node;
		node.tag = tag;
		node.parent = parent;
		nodes.push_back(std::move(node));
		return nodes.size() - 1;
	}
};

} // namespace duckdb
