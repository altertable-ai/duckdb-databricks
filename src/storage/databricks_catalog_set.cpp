#include "storage/databricks_catalog_set.hpp"

#include "duckdb/main/client_context.hpp"
#include "duckdb/transaction/transaction.hpp"
#include "storage/databricks_catalog.hpp"

#include <algorithm>

namespace duckdb {

DatabricksCatalogSet::DatabricksCatalogSet(Catalog &catalog) : catalog(catalog) {
}

void DatabricksCatalogSet::LoadLocked(ClientContext &context) {
	if (!is_loaded) {
		entries = LoadEntries(context);
		is_loaded = true;
	}
}

shared_ptr<CatalogEntry> DatabricksCatalogSet::FindLocked(const Identifier &name) const {
	for (auto &entry : entries) {
		if (entry->name == name) {
			return entry;
		}
	}
	return nullptr;
}

void DatabricksCatalogSet::StartTransaction(ClientContext &context) const {
	if (context.transaction.HasActiveTransaction()) {
		Transaction::Get(context, catalog.GetAttached());
	}
}

void DatabricksCatalogSet::Load(ClientContext &context) {
	lock_guard<mutex> guard(lock);
	LoadLocked(context);
}

shared_ptr<CatalogEntry> DatabricksCatalogSet::Find(const Identifier &name) {
	lock_guard<mutex> guard(lock);
	return FindLocked(name);
}

optional_ptr<CatalogEntry> DatabricksCatalogSet::GetEntry(ClientContext &context, const Identifier &name) {
	StartTransaction(context);
	lock_guard<mutex> guard(lock);
	LoadLocked(context);
	return FindLocked(name).get();
}

void DatabricksCatalogSet::Scan(ClientContext &context, const std::function<void(CatalogEntry &)> &callback) {
	StartTransaction(context);
	vector<shared_ptr<CatalogEntry>> snapshot;
	{
		lock_guard<mutex> guard(lock);
		LoadLocked(context);
		snapshot = entries;
	}
	for (auto &entry : snapshot) {
		callback(*entry);
	}
}

void DatabricksCatalogSet::Erase(const Identifier &name) {
	vector<shared_ptr<CatalogEntry>> removed;
	{
		lock_guard<mutex> guard(lock);
		auto kept = std::stable_partition(entries.begin(), entries.end(),
		                                  [&](const shared_ptr<CatalogEntry> &entry) { return entry->name != name; });
		removed.assign(kept, entries.end());
		entries.erase(kept, entries.end());
	}
	catalog.Cast<DatabricksCatalog>().RetireEntries(std::move(removed));
}

void DatabricksCatalogSet::ClearEntries() {
	vector<shared_ptr<CatalogEntry>> cleared;
	{
		lock_guard<mutex> guard(lock);
		cleared.swap(entries);
		is_loaded = false;
	}
	catalog.Cast<DatabricksCatalog>().RetireEntries(std::move(cleared));
}

} // namespace duckdb
