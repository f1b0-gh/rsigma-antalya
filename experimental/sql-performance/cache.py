"""Process-local immutable compilation results keyed by the complete request."""
import copy
import json


class CompilationCache:
    def __init__(self):
        self.entries={}

    def get(self,request,compile):
        key=json.dumps(request,sort_keys=True,separators=(',',':'),allow_nan=False)
        if key not in self.entries:
            self.entries[key]=copy.deepcopy(compile(request))
        return copy.deepcopy(self.entries[key])
