<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Http;

final class StaticFiles {
	public const array TYPES = array('html'=>'text/html; charset=utf-8','htm'=>'text/html; charset=utf-8','css'=>'text/css; charset=utf-8','js'=>'text/javascript; charset=utf-8','mjs'=>'text/javascript; charset=utf-8','json'=>'application/json','map'=>'application/json','xml'=>'application/xml','txt'=>'text/plain; charset=utf-8','md'=>'text/markdown; charset=utf-8','csv'=>'text/csv; charset=utf-8','svg'=>'image/svg+xml','png'=>'image/png','jpg'=>'image/jpeg','jpeg'=>'image/jpeg','gif'=>'image/gif','webp'=>'image/webp','avif'=>'image/avif','ico'=>'image/x-icon','bmp'=>'image/bmp','woff'=>'font/woff','woff2'=>'font/woff2','ttf'=>'font/ttf','otf'=>'font/otf','mp3'=>'audio/mpeg','ogg'=>'audio/ogg','wav'=>'audio/wav','mp4'=>'video/mp4','webm'=>'video/webm','pdf'=>'application/pdf','zip'=>'application/zip','gz'=>'application/gzip','tar'=>'application/x-tar','wasm'=>'application/wasm','php'=>'text/plain; charset=utf-8');

	private readonly string $root;
	private readonly string $prefix;

	public function __construct(string $directory,string $prefix = '/',private readonly array $index = array('index.html'),private readonly int $maxAge = 0,private readonly bool $dotfiles = false,private readonly array $headers = array()){
		$root = realpath($directory);
		if($root === false or is_dir($root) === false){
			throw new \InvalidArgumentException('The directory '.$directory.' does not exist');
		}
		$this->root = rtrim($root,DIRECTORY_SEPARATOR);
		$this->prefix = chr(47).trim($prefix,'/');
	}
	public static function type(string $path) : string {
		return self::TYPES[strtolower(pathinfo($path,PATHINFO_EXTENSION))] ?? 'application/octet-stream';
	}
	public function resolve(string $path) : ? string {
		$path = rawurldecode($path);
		if($this->prefix !== '/'){
			if($path !== $this->prefix and str_starts_with($path,$this->prefix.'/') === false){
				return null;
			}
			$path = substr($path,strlen($this->prefix));
		}
		if(str_contains($path,chr(0)) or str_contains($path,chr(92))){
			return null;
		}
		foreach(explode('/',$path) as $segment){
			if($segment === '..' or ($this->dotfiles === false and $segment !== strval(null) and $segment[0] === chr(46))){
				return null;
			}
		}
		$target = realpath($this->root.DIRECTORY_SEPARATOR.ltrim($path,'/'));
		if($target === false or ($target !== $this->root and str_starts_with($target,$this->root.DIRECTORY_SEPARATOR) === false)){
			return null;
		}
		if(is_dir($target)){
			foreach($this->index as $name){
				if(is_file($target.DIRECTORY_SEPARATOR.$name)){
					return $target.DIRECTORY_SEPARATOR.$name;
				}
			}
			return null;
		}
		return (is_file($target) and is_readable($target)) ? $target : null;
	}
	public function __invoke(Request $request,? callable $next = null) : mixed {
		$method = $request->getMethod();
		$file = ($method === 'GET' or $method === 'HEAD') ? $this->resolve($request->getUri()->path) : null;
		if(is_null($file)){
			if(is_null($next) === false){
				return $next($request);
			}
			return ($method === 'GET' or $method === 'HEAD') ? Response::text('Not Found',404) : Response::text('Method Not Allowed',405,array('allow'=>'GET, HEAD'));
		}
		return self::serve($request,$file,$this->maxAge,$this->headers);
	}
	public static function serve(Request $request,string $file,int $maxAge = 0,iterable $extra = array()) : Response {
		clearstatcache(true,$file);
		$stat = @stat($file);
		if($stat === false){
			return Response::text('Not Found',404);
		}
		$size = intval($stat['size']);
		$modified = intval($stat['mtime']);
		$etag = 'W/"'.dechex($size).chr(45).dechex($modified).'"';
		$headers = Headers::from($extra)->default('content-type',self::type($file))->set('etag',$etag)->set('last-modified',Headers::date($modified))->set('accept-ranges','bytes')->default('cache-control',$maxAge > 0 ? 'public, max-age='.$maxAge : 'no-cache');
		$given = $request->getHeaders();
		if($given->has('if-none-match')){
			$tags = array_map(static fn(string $tag) : string => preg_replace('~^w/~',strval(null),$tag),$given->tokens('if-none-match'));
			if(in_array(chr(42),$tags,true) or in_array(strtolower(substr($etag,2)),$tags,true)){
				return new Response(304,$headers);
			}
		} else if($given->has('if-modified-since')){
			$since = strtotime(strval($given->first('if-modified-since')));
			if($since !== false and $modified <= $since){
				return new Response(304,$headers);
			}
		}
		$range = $given->first('range');
		if(is_null($range) === false and $given->has('if-range')){
			$condition = strval($given->first('if-range'));
			$range = ($condition === $etag or (str_starts_with($condition,'W/') === false and str_starts_with($condition,chr(34)) === false and strtotime($condition) === $modified)) ? $range : null;
		}
		if(is_null($range) === false and preg_match('/^bytes=(\d*)-(\d*)$/',trim($range),$match) === 1 and $match[0] !== 'bytes=-'){
			if($match[1] === strval(null)){
				$start = max(0,$size - intval($match[2]));
				$end = $size - 1;
			} else {
				$start = intval($match[1]);
				$end = $match[2] === strval(null) ? $size - 1 : min(intval($match[2]),$size - 1);
			}
			if($start > $end or $start >= $size){
				return new Response(416,$headers->set('content-range','bytes */'.$size));
			}
			$headers->set('content-range','bytes '.$start.chr(45).$end.chr(47).$size);
			return new Response(206,$headers,$request->getMethod() === 'HEAD' ? Body::from(null) : Body::file($file,$start,$end - $start + 1));
		}
		if($request->getMethod() === 'HEAD'){
			return new Response(200,$headers->set('content-length',$size));
		}
		return new Response(200,$headers,Body::file($file));
	}
}

?>