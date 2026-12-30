<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Tests;

$root = dirname(__DIR__);

$revolt = array_filter(array(getenv('ASYNCIO_REVOLT') ?: null,getenv('ASYNCIO_REVOLT') ? getenv('ASYNCIO_REVOLT').'/src' : null,$root.'/vendor/revolt/event-loop/src',dirname($root,2).'/revolt/event-loop/src'),fn(? string $path) : bool => is_null($path) === false and is_file($path.'/EventLoop.php'));

spl_autoload_register(static function(string $class) use($root,$revolt) : void {
	foreach(array('Tak\\Asyncio\\'=>$root.'/src','Revolt\\'=>current($revolt)) as $prefix => $folder){
		if(str_starts_with($class,$prefix) and is_string($folder)){
			$file = $folder.DIRECTORY_SEPARATOR.str_replace(chr(92),DIRECTORY_SEPARATOR,substr($class,strlen($prefix))).'.php';
			if(file_exists($file)){
				require $file;
			}
		}
	}
});

foreach(json_decode(file_get_contents($root.'/composer.json'),true)['autoload']['files'] as $file){
	require_once $root.DIRECTORY_SEPARATOR.$file;
}

getenv('ASYNCIO_AUTOLOAD') || putenv('ASYNCIO_AUTOLOAD='.__FILE__);

?>