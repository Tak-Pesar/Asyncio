<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Tests;

use Tak\Asyncio\Loop;

use function Tak\Asyncio\map;

use function Tak\Asyncio\delay;

use function Tak\Asyncio\File\read;

use function Tak\Asyncio\File\write;

use function Tak\Asyncio\File\openFile;

use function Tak\Asyncio\File\exists;

use function Tak\Asyncio\File\isFile;

use function Tak\Asyncio\File\isDirectory;

use function Tak\Asyncio\File\getSize;

use function Tak\Asyncio\File\touch;

use function Tak\Asyncio\File\move;

use function Tak\Asyncio\File\listFiles;

use function Tak\Asyncio\File\deleteFile;

use function Tak\Asyncio\File\createDirectory;

use function Tak\Asyncio\File\deleteDirectory;

use function Tak\Asyncio\File\getFileDriver;

function folder() : string {
	$directory = sys_get_temp_dir().DIRECTORY_SEPARATOR.'asyncio-file-'.getmypid().'-'.mt_rand();
	mkdir($directory);
	return $directory;
}

function wipe(string $directory) : void {
	foreach(array_diff(scandir($directory),array('.','..')) as $item){
		$path = $directory.DIRECTORY_SEPARATOR.$item;
		is_dir($path) ? wipe($path) : unlink($path);
	}
	rmdir($directory);
}

test('file : reads and writes plain paths , empty files , large files and unusual names',function() : void {
	$directory = folder();
	$file = $directory.DIRECTORY_SEPARATOR.'plain.bin';
	$content = random_bytes(1 << 16);
	same(strlen($content),write($file,$content));
	same($content,read($file),'A plain path is read back');
	same(5,write($file,'short'),'A second write replaces the file');
	same('short',read($file));
	same(0,write($file,strval(null)));
	same(strval(null),read($file),'An empty file reads as an empty string');
	$large = str_repeat(random_bytes(1 << 10),8 << 10);
	same(strlen($large),write($file,$large));
	truthy(read($file) === $large,'8 MB are read back unchanged');
	$binary = implode(array_map(chr(...),range(0,255)));
	same(256,write($file,$binary));
	same($binary,read($file),'Every byte value survives');
	foreach(array('فایل آزمایشی 文件.txt','a name with spaces & signs #1 (copy).txt','.hidden','no-extension') as $name){
		$path = $directory.DIRECTORY_SEPARATOR.$name;
		same(strlen($name),write($path,$name));
		same($name,read($path),'The file '.$name.' is read back');
	}
	$current = getcwd();
	chdir($directory);
	try {
		same(8,write('relative.txt','relative'));
		same('relative',read('relative.txt'));
		same('relative',read('.'.DIRECTORY_SEPARATOR.'relative.txt'));
		same('relative',file_get_contents($directory.DIRECTORY_SEPARATOR.'relative.txt'));
	} finally {
		chdir($current);
	}
	same('re',getFileDriver()->read($directory.DIRECTORY_SEPARATOR.'relative.txt',2),'A length limits what is read');
	same('relative',getFileDriver()->read($directory.DIRECTORY_SEPARATOR.'relative.txt',100));
	wipe($directory);
});

test('file : reads and writes paths behind a stream wrapper',function() : void {
	$directory = folder();
	$file = $directory.DIRECTORY_SEPARATOR.'wrapped.txt';
	same(5,write('file://'.$file,'hello'));
	same('hello',read($file),'The file wrapper writes the same file');
	same('hello',read('file://'.$file),'The file wrapper is read back');
	same('he',getFileDriver()->read('file://'.$file,2));
	same('Hello',read('data://text/plain;base64,SGVsbG8='));
	same(strval(null),read('php://memory'));
	same(3,write('php://memory','abc'));
	same(3,write('php://temp','abc'));
	if(extension_loaded('zlib')){
		$packed = $directory.DIRECTORY_SEPARATOR.'packed.gz';
		$content = str_repeat('compressed text ',4096);
		same(strlen($content),write('compress.zlib://'.$packed,$content));
		truthy(filesize($packed) < strlen($content),'The zlib wrapper did not compress the file');
		same($content,read('compress.zlib://'.$packed));
		same(10,strlen(getFileDriver()->read('compress.zlib://'.$packed,10)));
	}
	throws(\Exception::class,fn() : string => read('file://'.$directory.DIRECTORY_SEPARATOR.'missing.txt'),'Could not open file');
	throws(\Exception::class,fn() : int => write('file://'.$directory.DIRECTORY_SEPARATOR.'missing'.DIRECTORY_SEPARATOR.'file.txt','x'),'Could not open file');
	throws(\Exception::class,fn() : string => read('unknown-wrapper://nothing'),'Could not open file');
	wipe($directory);
});

test('file : reads a file that is packed inside a phar archive',function() : void {
	extension_loaded('phar') || skip('The phar extension is not loaded');
	$archive = sys_get_temp_dir().DIRECTORY_SEPARATOR.'asyncio-file-'.getmypid().'-'.mt_rand().'.tar';
	$content = json_encode(array('FLOOD_WAIT_%d'=>'A wait of %d seconds is required'));
	$large = random_bytes(300000);
	$phar = new \PharData($archive);
	$phar->addFromString('src/Errors/errors.json',$content);
	$phar->addFromString('src/large.bin',$large);
	$phar->addFromString('empty.txt',strval(null));
	unset($phar);
	$base = 'phar://'.$archive.'/';
	same($content,read($base.'src/Errors/errors.json'));
	truthy(read($base.'src/large.bin') === $large,'A large packed file is not read whole');
	same(strval(null),read($base.'empty.txt'));
	same(100000,strlen(getFileDriver()->read($base.'src/large.bin',100000)),'A length longer than one chunk is honoured');
	same($content,openFile($base.'src/Errors/errors.json','rb')->read());
	same(array(true,true,false),array(exists($base.'src/Errors/errors.json'),isFile($base.'src/Errors/errors.json'),isFile($base.'src/Errors')));
	same(array(true,false),array(isDirectory($base.'src/Errors'),exists($base.'src/missing.json')));
	same(strlen($large),getSize($base.'src/large.bin'));
	same(array('Errors','large.bin'),listFiles($base.'src'));
	same(array_fill(0,8,$content),map(range(1,8),fn() : string => read($base.'src/Errors/errors.json')),'Tasks read the same archive together');
	throws(\Exception::class,fn() : string => read($base.'src/Errors/missing.json'),'Could not open file');
	throws(\Exception::class,fn() : string => read('phar://'.$archive.'.missing/file.json'),'Could not open file');
	$result = script('phar',array($base.'src/Errors/errors.json'));
	same(array(array_fill(0,4,$content),strval(null),0),array($result->json(),$result->stderr,$result->code),'The archive is not read before the loop runs');
	unlink($archive);
});

test('file : missing files and folders fail the same way without a warning',function() : void {
	$directory = folder();
	$missing = $directory.DIRECTORY_SEPARATOR.'missing';
	throws(\Exception::class,fn() : string => read($missing),'Could not open file : '.$missing);
	if(Suite::WINDOWS){
		throws(\Exception::class,fn() : string => read($directory),'Could not open file');
	} else {
		same(strval(null),read($directory),'A folder reads as an empty string');
	}
	throws(\Exception::class,fn() : int => write($missing.DIRECTORY_SEPARATOR.'deep'.DIRECTORY_SEPARATOR.'file.txt','x'),'Could not open file');
	throws(\Exception::class,fn() : int => write($directory,'x'),'Could not open file');
	throws(\Exception::class,fn() : object => openFile($missing,'rb'),'Could not open file');
	throws(\Exception::class,fn() : int => getSize($missing),'Could not determine file size');
	throws(\Exception::class,fn() : array => listFiles($missing),'Failed to list directory');
	same(array(false,false,false),array(exists($missing),isFile($missing),isDirectory($missing)));
	same(false,deleteFile($missing),'Deleting a missing file answers false');
	same(false,move($missing,$missing.'-moved'),'Moving a missing file answers false');
	same(false,deleteDirectory($missing),'Deleting a missing folder answers false');
	same(false,touch($missing.DIRECTORY_SEPARATOR.'deep'.DIRECTORY_SEPARATOR.'file.txt'),'Touching inside a missing folder answers false');
	same(true,createDirectory($missing));
	same(false,createDirectory($missing),'Creating a folder twice answers false');
	same(false,deleteFile($missing),'A folder is not deleted as a file');
	same(array(),listFiles($missing));
	wipe($directory);
});

test('file : the helpers check , measure , touch , move , list and delete',function() : void {
	$directory = folder();
	$file = $directory.DIRECTORY_SEPARATOR.'a.txt';
	same(5,write($file,'hello'));
	same(array(true,true,false),array(exists($file),isFile($file),isDirectory($file)));
	same(array(true,false,true),array(exists($directory),isFile($directory),isDirectory($directory)));
	same(5,getSize($file));
	same(0,write($directory.DIRECTORY_SEPARATOR.'empty.txt',strval(null)));
	same(0,getSize($directory.DIRECTORY_SEPARATOR.'empty.txt'));
	$touched = $directory.DIRECTORY_SEPARATOR.'touched.txt';
	same(true,touch($touched),'Touching creates the file');
	same(array(true,0),array(is_file($touched),filesize($touched)));
	same(true,touch($touched,1000000000,1000000001));
	clearstatcache();
	same(array(1000000000,1000000001),array(filemtime($touched),fileatime($touched)));
	same(true,touch($touched,1500000000));
	clearstatcache();
	same(1500000000,filemtime($touched));
	same(true,touch($file),'Touching keeps an existing file');
	same('hello',read($file));
	same(true,move($file,$directory.DIRECTORY_SEPARATOR.'b.txt'));
	same(array(false,'hello'),array(exists($file),read($directory.DIRECTORY_SEPARATOR.'b.txt')));
	$nested = $directory.DIRECTORY_SEPARATOR.'x'.DIRECTORY_SEPARATOR.'y'.DIRECTORY_SEPARATOR.'z';
	same(true,createDirectory($nested));
	same(true,isDirectory($nested));
	same(false,createDirectory($directory.DIRECTORY_SEPARATOR.'p'.DIRECTORY_SEPARATOR.'q',0777,false),'A nested folder needs the recursive flag');
	same(1,write($nested.DIRECTORY_SEPARATOR.'deep.txt','d'));
	same(array('b.txt','empty.txt','touched.txt','x'),listFiles($directory));
	same(array('x','touched.txt','empty.txt','b.txt'),listFiles($directory,SCANDIR_SORT_DESCENDING));
	same(true,move($directory.DIRECTORY_SEPARATOR.'x',$directory.DIRECTORY_SEPARATOR.'renamed'));
	same('d',read($directory.DIRECTORY_SEPARATOR.'renamed'.DIRECTORY_SEPARATOR.'y'.DIRECTORY_SEPARATOR.'z'.DIRECTORY_SEPARATOR.'deep.txt'));
	same(true,deleteFile($touched));
	same(false,exists($touched));
	same(true,deleteDirectory($directory.DIRECTORY_SEPARATOR.'renamed'),'A folder is deleted with everything inside');
	same(false,exists($directory.DIRECTORY_SEPARATOR.'renamed'));
	same(true,deleteDirectory($directory));
	same(false,is_dir($directory));
});

test('file : opened files read in pieces and write everything',function() : void {
	$directory = folder();
	$file = $directory.DIRECTORY_SEPARATOR.'opened.bin';
	$content = random_bytes(3 << 20);
	$writer = openFile($file,'wb');
	same(strlen($content),$writer->write($content));
	same(4,$writer->write('tail'));
	same(0,$writer->write(strval(null)));
	$writer->close();
	$writer->close();
	same(strlen($content) + 4,filesize($file));
	$reader = openFile($file,'rb');
	same(substr($content,0,10),$reader->read(10));
	$rest = strval(null);
	while(($piece = $reader->read(1 << 16)) !== strval(null)){
		$rest .= $piece;
	}
	truthy($rest === substr($content,10).'tail','The pieces do not add up to the file');
	same(strval(null),$reader->read());
	$reader->close();
	$reader = openFile($file,'rb');
	truthy($reader->read() === $content.'tail','The file is not read at once');
	unset($reader);
	$appender = openFile($file,'ab');
	same(5,$appender->write('added'));
	unset($appender);
	same('tailadded',substr(read($file),-9));
	$both = openFile($file,'cb+');
	same(3,$both->write('NEW'));
	same(substr($content,3,5),$both->read(5));
	$both->close();
	same('NEW',substr(read($file),0,3));
	throws(\Exception::class,fn() : object => openFile($directory.DIRECTORY_SEPARATOR.'none'.DIRECTORY_SEPARATOR.'x','wb'),'Could not open file');
	wipe($directory);
});

test('file : many tasks read and write their own files while the loop keeps running',function() : void {
	$directory = folder();
	$ticks = 0;
	$ticker = Loop::repeat(0.001,function() use(& $ticks) : void {
		$ticks++;
	});
	$amount = Suite::scale(60,8);
	$sizes = map(range(1,$amount),function(int $number) use($directory) : int {
		$file = $directory.DIRECTORY_SEPARATOR.'task-'.$number.'.bin';
		$content = str_repeat(chr(64 + $number % 26),$number << 12);
		write($file,$content);
		delay(0.001);
		$back = read($file);
		same($content,$back,'The file of task '.$number.' was mixed up');
		same(strlen($content),getSize($file));
		truthy(isFile($file) and deleteFile($file));
		return strlen($back);
	},8);
	Loop::cancel($ticker);
	same(array_map(static fn(int $number) : int => $number << 12,range(1,$amount)),array_values($sizes));
	same(array(),listFiles($directory));
	truthy($ticks > 0,'The loop did not run while the files were used');
	wipe($directory);
});

test('file : works before the loop runs and outside of a task',function() : void {
	$directory = folder();
	$result = script('files',array($directory));
	same(array(strval(null),0),array($result->stderr,$result->code));
	same(array(9,'top level','top level',true,true,true,9,true,true,true,array('made','moved.txt','top.txt'),true,true,true,'top level','top level'),$result->json());
	wipe($directory);
});

?>