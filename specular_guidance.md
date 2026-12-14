YogaDB (a key-value store with MVCC) Modeling Guidance
---------------------------

Goal

 * Assess correctness risks across YogaDB especially with respect to MVCC and readers
   seeing a correct snapshot and writers never blocking readers.
   
Scope

 * In scope: everything is in scope above the standard Go librarys.
 
 * Out of scope: the Go standard library packages.
 
Priority Questions

 * Can reader goroutines and writer goroutines both accesing YogaDB deadlock? Do read transactions
   only see a consistent snapshot of data? Do write transactions prevent reads (they should not)
   Except for the maintenance operations of Clear, Vaccum,
   and DeleteRange, do writers ever block readers? (they should not) Do we have livelock? Do we have accidental
   data loss due to frozen memtable (frozen is normal part of operation, but we did see prior
   bugs in this area).

