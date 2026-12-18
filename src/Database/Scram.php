<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database;

use Tak\Asyncio\Database\Errors\AuthenticationError;

final class Scram {
	private string $nonce;
	private string $bare;
	private string $signature;

	public function __construct(private readonly string $algorithm,string $username,private readonly string $password,? string $nonce = null){
		$this->nonce = is_null($nonce) ? base64_encode(random_bytes(18)) : $nonce;
		$this->bare = 'n='.str_replace(array(chr(61),chr(44)),array('=3D','=2C'),$username).',r='.$this->nonce;
	}
	public static function prepare(string $password) : string {
		if(preg_match('/[^\x20-\x7e]/',$password) and class_exists(\Normalizer::class)){
			$normalized = \Normalizer::normalize($password,\Normalizer::FORM_KC);
			return is_string($normalized) ? $normalized : $password;
		}
		return $password;
	}
	public function first() : string {
		return 'n,,'.$this->bare;
	}
	public function final(string $message) : string {
		$fields = self::fields($message);
		if(isset($fields['r'],$fields['s'],$fields['i']) === false){
			throw new AuthenticationError('Malformed SCRAM challenge'.(isset($fields['e']) ? ' , '.$fields['e'] : strval(null)));
		}
		$iterations = intval($fields['i']);
		$salt = base64_decode($fields['s'],true);
		if(str_starts_with($fields['r'],$this->nonce) === false or strlen($fields['r']) <= strlen($this->nonce) or $iterations < 1 or $salt === false){
			throw new AuthenticationError('Invalid SCRAM challenge from the server');
		}
		$salted = hash_pbkdf2($this->algorithm,$this->password,$salt,$iterations,0,true);
		$client = hash_hmac($this->algorithm,'Client Key',$salted,true);
		$final = 'c=biws,r='.$fields['r'];
		$auth = $this->bare.chr(44).$message.chr(44).$final;
		$proof = $client ^ hash_hmac($this->algorithm,$auth,hash($this->algorithm,$client,true),true);
		$this->signature = hash_hmac($this->algorithm,$auth,hash_hmac($this->algorithm,'Server Key',$salted,true),true);
		return $final.',p='.base64_encode($proof);
	}
	public function verify(string $message) : void {
		$fields = self::fields($message);
		if(isset($fields['e'])){
			throw new AuthenticationError('SCRAM authentication failed , '.$fields['e']);
		}
		if(isset($this->signature,$fields['v']) === false or hash_equals($this->signature,strval(base64_decode($fields['v'],true))) === false){
			throw new AuthenticationError('The server signature does not match');
		}
	}
	private static function fields(string $message) : array {
		$fields = array();
		foreach(explode(chr(44),$message) as $part){
			if(strlen($part) >= 2 and $part[1] === chr(61)){
				$fields[$part[0]] = substr($part,2);
			}
		}
		return $fields;
	}
}

?>