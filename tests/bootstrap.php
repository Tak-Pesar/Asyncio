<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Tests;

$root = dirname(__DIR__);

$revolt = array_filter(array(getenv('ASYNCIO_REVOLT') ?: null,$root.'/vendor/revolt/event-loop/src',dirname($root,2).'/revolt/event-loop/src'),fn(? string $path) : bool => is_null($path) === false and is_file($path.'/EventLoop.php'));

if(empty($revolt) and extension_loaded('swoole') === false){
	fwrite(STDERR,'The revolt event loop was not found , point ASYNCIO_REVOLT at the src folder of revolt/event-loop or load the swoole extension'.PHP_EOL);
	exit(2);
}

spl_autoload_register(static function(string $class) use($root,$revolt) : void {
	foreach(array('Tak\\Asyncio\\'=>$root.'/src','Revolt\\'=>current($revolt)) as $prefix => $folder){
		if(str_starts_with($class,$prefix) and is_string($folder)){
			$file = $folder.DIRECTORY_SEPARATOR.str_replace(chr(92),DIRECTORY_SEPARATOR,substr($class,strlen($prefix))).'.php';
			if(is_file($file)){
				require $file;
			}
		}
	}
});

foreach(json_decode(file_get_contents($root.'/composer.json'),true)['autoload']['files'] as $file){
	require_once $root.DIRECTORY_SEPARATOR.$file;
}

?>