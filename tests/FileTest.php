<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Tests;

use function Tak\Asyncio\File\read;

use function Tak\Asyncio\File\write;

test('file : reads and writes plain paths and paths behind a stream wrapper',function() : void {
	$file = tempnam(sys_get_temp_dir(),'asyncio-file-');
	$content = random_bytes(1 << 16);
	same(strlen($content),write($file,$content));
	same($content,read($file),'A plain path is read back');
	same(5,write('file://'.$file,'hello'));
	same('hello',read($file),'The file wrapper writes the same file');
	same('hello',read('file://'.$file),'The file wrapper is read back');
	unlink($file);
});

test('file : reads a file that is packed inside a phar archive',function() : void {
	extension_loaded('phar') || skip('The phar extension is not loaded');
	$archive = sys_get_temp_dir().DIRECTORY_SEPARATOR.'asyncio-file-'.getmypid().'-'.mt_rand().'.tar';
	$content = json_encode(array('FLOOD_WAIT_%d'=>'A wait of %d seconds is required'));
	$phar = new \PharData($archive);
	$phar->addFromString('src/Errors/errors.json',$content);
	unset($phar);
	same($content,read('phar://'.$archive.'/src/Errors/errors.json'));
	throws(\Exception::class,fn() : string => read('phar://'.$archive.'/src/Errors/missing.json'),'Could not');
	unlink($archive);
});

?>