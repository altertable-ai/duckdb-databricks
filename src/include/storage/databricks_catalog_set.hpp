#pragma once

#include "duckdb/catalog/catalog_entry.hpp"
#include "duckdb/common/mutex.hpp"

#include <functional>

namespace duckdb {
class Catalog;
class ClientContext;

//! Catalog entries that are listed from the warehouse on first use and kept until they are cleared.
//! Removed entries stay alive until every transaction that could have seen them has ended.
class DatabricksCatalogSet {
public:
	explicit DatabricksCatalogSet(Catalog &catalog);
	virtual ~DatabricksCatalogSet() = default;

	//! The returned entry stays valid until the transaction ends.
	optional_ptr<CatalogEntry> GetEntry(ClientContext &context, const Identifier &name);
	void Scan(ClientContext &context, const std::function<void(CatalogEntry &)> &callback);
	//! Loads the set. ATTACH calls this directly because the database has no transaction manager yet.
	void Load(ClientContext &context);
	//! Looks only at entries that are already loaded
	shared_ptr<CatalogEntry> Find(const Identifier &name);
	void ClearEntries();
	//! Drop one cached entry. A set that was never loaded stays unloaded.
	void Erase(const Identifier &name);

protected:
	virtual vector<shared_ptr<CatalogEntry>> LoadEntries(ClientContext &context) = 0;

	Catalog &catalog;

private:
	void LoadLocked(ClientContext &context);
	shared_ptr<CatalogEntry> FindLocked(const Identifier &name) const;
	//! Entries are kept alive for the transactions that started before their removal
	void StartTransaction(ClientContext &context) const;

	mutex lock;
	bool is_loaded = false;
	vector<shared_ptr<CatalogEntry>> entries;
};

} // namespace duckdb
