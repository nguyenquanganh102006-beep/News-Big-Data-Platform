"""Identifiers are entirely internal. No interpolated user SQL."""
from .base import Engine


class SQL(Engine):
    def _statement(self,snap,name,keys,predicate):
        quoted = ", ".join(f'"{key}"' for key in keys)
        select = quoted+", " if quoted else ""
        statement = f"SELECT {select}count(*) FROM {self._table(snap,name)}"
        args=[]
        if predicate:
            col,word=predicate
            statement+=" WHERE "+self._contains(col)
            args.append(word)
        if keys:
            statement+=" GROUP BY "+quoted
        return statement,args

    def _group(self,snap,name,keys,predicate):
        sql,args=self._statement(snap,name,keys,predicate)
        self._thread.last=sql,args
        return self._query(sql,args)

    def explain(self,qid=None):
        # Trino profiles only the pilot warm-up statement. No ANALYZE during timed samples.
        from .trino import Trino
        sql,args=self._thread.last
        prefix="EXPLAIN ANALYZE " if isinstance(self,Trino) else "EXPLAIN "
        return self._query(prefix+sql,args)
