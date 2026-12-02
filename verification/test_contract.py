from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import threading
import pytest
import py7zr
from py7zr.io import Py7zIO, WriterFactory

class Output(Py7zIO):
 def __init__(self): self.data=bytearray();self.closed=False
 def write(self,s): assert not self.closed;self.data.extend(s);return len(s)
 def read(self,size=None): return bytes(self.data if size is None else self.data[:size])
 def seek(self,offset,whence=0):return 0
 def flush(self):pass
 def size(self):return len(self.data)
 def close(self):self.closed=True
class Factory(WriterFactory):
 def __init__(self):self.products={};self.lock=threading.Lock()
 def create(self,name):
  with self.lock:self.products[name]=Output();return self.products[name]
 def total(self):return sum(len(x.data) for x in self.products.values())
def archive(path,members):
 with py7zr.SevenZipFile(path,'w') as z:
  for name,data in members:z.writestr(data,name)
 return path
@pytest.mark.parametrize('kw', [{'max_member_bytes':False},{'max_total_bytes':True},{'max_decoded_bytes':-1}])
def test_invalid_budgets(tmp_path,kw):
 a=archive(tmp_path/'x.7z',[('a',b'x')])
 with pytest.raises((TypeError,ValueError)):py7zr.SevenZipFile(a,**kw)
@pytest.mark.parametrize('limit,success',[(0,False),(9,False),(10,True)])
def test_member_boundary_before_factory_write(tmp_path,limit,success):
 a=archive(tmp_path/'x.7z',[('a',b'x'*10)]);f=Factory()
 with py7zr.SevenZipFile(a,max_member_bytes=limit) as z:
  if success:z.extractall(factory=f)
  else:
   with pytest.raises(py7zr.QuotaExceededError) as caught:z.extractall(factory=f)
   assert caught.value.scope=='member';assert f.total()<=limit
   assert all(x.closed for x in f.products.values())
 if success:assert f.products['a'].data==b'x'*10
@pytest.mark.parametrize('which',['max_member_bytes','max_total_bytes','max_decoded_bytes'])
def test_same_size_exact_boundaries(tmp_path,which):
 a=archive(tmp_path/'x.7z',[('a',b'hello')]);f=Factory()
 with py7zr.SevenZipFile(a,**{which:5}) as z:z.extractall(factory=f)
 assert f.products['a'].data==b'hello'
def test_solid_skipped_bytes_consume_decoded_budget(tmp_path):
 a=archive(tmp_path/'x.7z',[('first',b'a'*100),('last',b'b'*10)]);f=Factory()
 with py7zr.SevenZipFile(a,max_decoded_bytes=50) as z:
  assert len(z.header.main_streams.unpackinfo.folders)==1
  with pytest.raises(py7zr.QuotaExceededError) as caught:z.extract(targets=['last'],factory=f)
 assert caught.value.scope=='decoded';assert f.total()==0

def test_reopen_and_preexisting_file_survive_failure(tmp_path):
 a=archive(tmp_path/'x.7z',[('a',b'hello')]);dest=tmp_path/'out';dest.mkdir();sentinel=dest/'keep';sentinel.write_bytes(b'original')
 with py7zr.SevenZipFile(a,max_total_bytes=0) as z:
  with pytest.raises(py7zr.QuotaExceededError):z.extractall(path=dest)
 assert sentinel.read_bytes()==b'original'
 with py7zr.SevenZipFile(a,max_total_bytes=5) as z:z.extractall(path=dest)
 assert (dest/'a').read_bytes()==b'hello'
def test_parallel_folders_share_total_budget(tmp_path):
 a=archive(tmp_path/'multi.7z',[('first',b'a'*64)])
 for i in range(1,5):
  with py7zr.SevenZipFile(a,'a') as z:z.writestr(bytes([65+i])*64,'member'+str(i))
 f=Factory()
 with py7zr.SevenZipFile(a,max_total_bytes=100) as z:
  assert len(z.header.main_streams.unpackinfo.folders)>1
  with pytest.raises(py7zr.QuotaExceededError):z.extractall(factory=f)
 assert f.total()<=100
 assert all(x.closed for x in f.products.values())
