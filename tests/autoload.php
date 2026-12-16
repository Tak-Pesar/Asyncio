<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Tests;

$root = dirname(__DIR__);

$composer = array_filter(array($root.'/vendor/autoload.php',dirname($root,2).'/autoload.php'),is_file(...));

if(empty($composer) === false and boolval(getenv('ASYNCIO_NO_COMPOSER')) === false){
	return require current($composer);
}

$revolt = array_filter(array(getenv('ASYNCIO_REVOLT') ?: null,getenv('ASYNCIO_REVOLT') ? getenv('ASYNCIO_REVOLT').'/src' : null,$root.'/vendor/revolt/event-loop/src',dirname($root,2).'/revolt/event-loop/src',dirname($root).'/event-loop/src',dirname($root).'/revolt/event-loop/src'),static fn(? string $path) : bool => is_null($path) === false and is_file($path.'/EventLoop.php'));

spl_autoload_register(static function(string $class) use($root,$revolt) : void {
	foreach(array('Tak\\Asyncio\\'=>$root.'/src','Revolt\\'=>current($revolt) ?: null) as $prefix => $directory){
		if(is_null($directory) === false and str_starts_with($class,$prefix)){
			$file = $directory.DIRECTORY_SEPARATOR.str_replace(chr(92),DIRECTORY_SEPARATOR,substr($class,strlen($prefix))).'.php';
			if(is_file($file)){
				require $file;
			}
			return;
		}
	}
});

foreach(json_decode(strval(file_get_contents($root.'/composer.json')),true)['autoload']['files'] ?? array() as $file){
	require_once $root.DIRECTORY_SEPARATOR.$file;
}

getenv('ASYNCIO_AUTOLOAD') || putenv('ASYNCIO_AUTOLOAD='.__FILE__);

return true;

?>