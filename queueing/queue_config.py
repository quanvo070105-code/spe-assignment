from typing import Optional
import math

class QueueConfig:
    VALID_MODELS = [
        "M/M/1",
        "M/M/1/K",
        "M/M/∞",
        "M/M/n/n",
        "M/M/c",
        "M/M/c/K",
    ]
    
    def __init__(self, model_type: str, c: Optional[int], B: Optional[int], mu: float):
        
        self.model_type = model_type
        self.c = c
        self.B = B
        self.mu = mu
        
        if model_type not in self.VALID_MODELS: 
            raise ValueError(f"Invalid model type: {model_type}. Valid models are: {', '.join(self.VALID_MODELS)}")
        
        if (isinstance(mu,bool) or not isinstance(mu, (int,float)) or not math.isfinite(mu) or mu <= 0):
             raise ValueError("Service rate (mu) must be greater than 0.")
         
        if model_type == "M/M/∞":
            if c is not None or B != 0:
                raise ValueError("For M/M/∞ model, c must be None and B must be 0.")
            
            K = None  # No capacity limit for M/M/∞
        else:
            if isinstance(c,bool) or not isinstance(c, int) or c is None or c <= 0:
                raise ValueError("For models other than M/M/∞, c must be a positive integer.")
            
            if B is not None and (isinstance(B, bool) or not isinstance(B, int) or B < 0):
                raise ValueError("Buffer size (B) must be a non-negative integer.")
            
            if model_type == "M/M/1" and (c != 1 or B is not None):
                raise ValueError("For M/M/1 model, c must be 1 and B must be None.")
            
            if model_type == "M/M/1/K" and (c != 1 or B is None):
                raise ValueError("For M/M/1/K model, c must be 1 and B must be a non-negative integer.")
            
            if model_type == "M/M/n/n" and (c < 2 or B != 0):
                    raise ValueError("For M/M/n/n model, B must be 0.")
                        
            if model_type == "M/M/c" and (c < 2 or B is not None):
                raise ValueError("For M/M/c model, B must be None or 0 and c must be a positive integer.")
            
            if model_type == "M/M/c/K" and (c < 2 or B is None):
                raise ValueError("For M/M/c/K model, B must be a non-negative integer.")
            
            if B is None:
                K = None  # No capacity limit if B is not provided
            else:
                K = c + B  # Total capacity is the number of servers plus the buffer size
            
        self.model_type = model_type
        self.c = c
        self.B = B
        self.K: Optional[int] = K
        self.mu = mu
            
            
        
        
        
        