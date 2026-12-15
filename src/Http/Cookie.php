<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Http;

final class Cookie implements \Stringable {
	public readonly int $created;

	public function __construct(public readonly string $name,public readonly string $value = '',public readonly ? int $expires = null,public readonly string $domain = '',public readonly string $path = '/',public readonly bool $secure = false,public readonly bool $httpOnly = false,public readonly ? string $sameSite = null,public readonly bool $hostOnly = true,public readonly ? int $maxAge = null,? int $created = null){
		if(preg_match('/^[!#$%&\'*+\-.^_`|~0-9a-zA-Z]+$/',$name) !== 1){
			throw new \InvalidArgumentException('Invalid cookie name');
		}
		if(preg_match('/[\x00-\x1f\x7f;]/',$value.$domain.$path)){
			throw new \InvalidArgumentException('The cookie '.$name.' contains forbidden characters');
		}
		$this->created = $created ?? time();
	}
	public static function parse(string $header,? Uri $origin = null,? int $now = null) : ? self {
		$now ??= time();
		$parts = explode(chr(59),$header);
		$pair = explode(chr(61),array_shift($parts),2);
		$name = trim($pair[0]);
		$value = trim($pair[1] ?? strval(null));
		if(count($pair) !== 2 or preg_match('/^[!#$%&\'*+\-.^_`|~0-9a-zA-Z]+$/',$name) !== 1 or preg_match('/[\x00-\x1f\x7f]/',$value) or strlen($header) > 4096){
			return null;
		}
		if(strlen($value) > 1 and $value[0] === chr(34) and $value[-1] === chr(34)){
			$value = substr($value,1,-1);
		}
		$expires = $maxAge = $sameSite = null;
		$domain = strval(null);
		$path = null;
		$secure = $httpOnly = false;
		foreach($parts as $part){
			$attribute = explode(chr(61),$part,2);
			$key = strtolower(trim($attribute[0]));
			$content = trim($attribute[1] ?? strval(null));
			switch($key){
				case 'expires':
					$time = strtotime($content);
					$expires = $time === false ? $expires : $time;
					break;
				case 'max-age':
					if(preg_match('/^-?\d+$/',$content)){
						$maxAge = intval($content);
					}
					break;
				case 'domain':
					$domain = strtolower(ltrim($content,chr(46)));
					break;
				case 'path':
					$path = str_starts_with($content,'/') ? $content : null;
					break;
				case 'secure':
					$secure = true;
					break;
				case 'httponly':
					$httpOnly = true;
					break;
				case 'samesite':
					$sameSite = in_array(strtolower($content),array('strict','lax','none'),true) ? ucfirst(strtolower($content)) : null;
					break;
			}
		}
		if(is_null($maxAge) === false){
			$expires = $maxAge <= 0 ? 0 : $now + $maxAge;
		}
		$hostOnly = true;
		if(is_null($origin) === false){
			$host = $origin->host;
			if($domain !== strval(null) and $domain !== $host){
				if(filter_var(trim($host,'[]'),FILTER_VALIDATE_IP) or str_ends_with($host,chr(46).$domain) === false or str_contains($domain,chr(46)) === false){
					return null;
				}
			}
			$hostOnly = $domain === strval(null);
			$domain = $hostOnly ? $host : $domain;
			if(is_null($path)){
				$cut = strrpos($origin->path,'/');
				$path = ($cut === false or $cut === 0) ? '/' : substr($origin->path,0,$cut);
			}
			if(($secure or str_starts_with($name,'__Secure-') or str_starts_with($name,'__Host-')) and $origin->isSecure() === false){
				return null;
			}
			if(str_starts_with($name,'__Secure-') and $secure === false){
				return null;
			}
			if(str_starts_with($name,'__Host-') and ($secure === false or $hostOnly === false or $path !== '/')){
				return null;
			}
			if($sameSite === 'None' and $secure === false){
				return null;
			}
		}
		try {
			return new self($name,$value,$expires,$domain,$path ?? '/',$secure,$httpOnly,$sameSite,$hostOnly,$maxAge,$now);
		} catch(\InvalidArgumentException){
			return null;
		}
	}
	public static function parseHeader(string $header) : array {
		$cookies = array();
		foreach(explode(chr(59),$header) as $pair){
			$parts = explode(chr(61),$pair,2);
			$name = trim($parts[0]);
			if(count($parts) === 2 and $name !== strval(null) and array_key_exists($name,$cookies) === false){
				$value = trim($parts[1]);
				$cookies[$name] = (strlen($value) > 1 and $value[0] === chr(34) and $value[-1] === chr(34)) ? substr($value,1,-1) : $value;
			}
		}
		return $cookies;
	}
	public function matches(Uri $uri) : bool {
		$host = $uri->host;
		if($this->hostOnly ? $host !== $this->domain : ($host !== $this->domain and (str_ends_with($host,chr(46).$this->domain) === false or filter_var(trim($host,'[]'),FILTER_VALIDATE_IP)))){
			return false;
		}
		if($this->secure and $uri->isSecure() === false){
			return false;
		}
		$path = $uri->path === strval(null) ? '/' : $uri->path;
		return $path === $this->path or (str_starts_with($path,$this->path) and (str_ends_with($this->path,'/') or $path[strlen($this->path)] === '/'));
	}
	public function isExpired(? int $now = null) : bool {
		return is_null($this->expires) === false and $this->expires <= ($now ?? time());
	}
	public function isSession() : bool {
		return is_null($this->expires);
	}
	public function getKey() : string {
		return $this->domain.chr(0).$this->path.chr(0).$this->name;
	}
	public function toArray() : array {
		return get_object_vars($this);
	}
	public static function fromArray(array $data) : self {
		return new self(strval($data['name']),strval($data['value'] ?? null),$data['expires'] ?? null,strval($data['domain'] ?? null),strval($data['path'] ?? '/'),boolval($data['secure'] ?? false),boolval($data['httpOnly'] ?? false),$data['sameSite'] ?? null,boolval($data['hostOnly'] ?? true),$data['maxAge'] ?? null,$data['created'] ?? null);
	}
	public function __toString() : string {
		$line = $this->name.chr(61).$this->value;
		if(is_null($this->expires) === false){
			$line .= '; Expires='.Headers::date($this->expires);
		}
		if(is_null($this->maxAge) === false){
			$line .= '; Max-Age='.$this->maxAge;
		}
		if($this->domain !== strval(null)){
			$line .= '; Domain='.$this->domain;
		}
		if($this->path !== strval(null)){
			$line .= '; Path='.$this->path;
		}
		return $line.($this->secure ? '; Secure' : strval(null)).($this->httpOnly ? '; HttpOnly' : strval(null)).(is_null($this->sameSite) ? strval(null) : '; SameSite='.$this->sameSite);
	}
}

?>