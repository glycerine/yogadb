YogaDB (a key-value store with MVCC) Modeling Guidance
---------------------------

Goal

 * Assess correctness risks across YogaDB especially with respect to MVCC and readers
   seeing a correct snapshot and writers never blocking readers. Assess the locking--
   it is complex and sophisticated and therefore a likely source of bugs -- look for 
   correctness and lack of deadlock. We want to demonstrate liveness if we can.
   Look for dirty reads after Rollback. Look for data consistency issues.

 * Drive spec creation bottom up from code, rather than crib from the prior top-down specs.
   This repo contains TLA+ and Lean specs creating during the design of the mechanism.
   I would prefer that you derive your spec from the existing implementation in .go code
   so that we catch actual bugs in the implementation, which may vary significantly 
   from the "design specs". We want to create new models of the implementation, so
   that errors we made from translating the original specs are caught by the new specs.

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
